import { MODEL_CATALOG, TASK_DEFAULTS } from './providerCatalog';
import type { ModelDefinition, ProviderFamily, RouteDecision, RoutingPolicy } from './types';
import { estimateTokenCount, qualityRank } from './utils';

interface RouterInput {
	policy: RoutingPolicy;
	availableProviders: Set<ModelDefinition['provider']>;
	promptText: string;
	expectedOutputTokens: number;
}

function modelId(model: ModelDefinition): string {
	return `${model.provider}:${model.model}`;
}

function score(model: ModelDefinition, priority: RoutingPolicy['priority']): number {
	if (priority === 'cost') {
		return model.costTier * 10 + model.latencyTier - model.jsonReliability;
	}
	if (priority === 'latency') {
		return model.latencyTier * 10 + model.costTier - model.jsonReliability;
	}
	return -qualityRank(model.qualityTier) * 10 + model.costTier + model.latencyTier - model.jsonReliability;
}

function estimatedCostUsd(model: ModelDefinition, promptText: string, expectedOutputTokens: number): number {
	const inputTokens = estimateTokenCount(promptText);
	const inputCost = (inputTokens / 1_000_000) * model.inputUsdPer1M;
	const outputCost = (expectedOutputTokens / 1_000_000) * model.outputUsdPer1M;
	return Number((inputCost + outputCost).toFixed(6));
}

function estimatedLatencyMs(model: ModelDefinition): number {
	if (model.latencyTier === 1) return 1200;
	if (model.latencyTier === 2) return 2600;
	return 4200;
}

function getModel(provider: ModelDefinition['provider'], model: string): ModelDefinition | undefined {
	return MODEL_CATALOG.find((entry) => entry.provider === provider && entry.model === model);
}

function parseModelId(id: string): { provider: ProviderFamily; model: string } | null {
	const [providerRaw, ...modelParts] = id.split(':');
	const provider = providerRaw?.trim() as ProviderFamily;
	const model = modelParts.join(':').trim();
	if (!model) {
		return null;
	}
	if (provider !== 'openai' && provider !== 'anthropic' && provider !== 'gemini') {
		return null;
	}
	return { provider, model };
}

function makeCustomModelDefinition(provider: ProviderFamily, model: string): ModelDefinition {
	const lower = model.toLowerCase();
	let qualityTier: ModelDefinition['qualityTier'] = 'medium';
	let costTier: ModelDefinition['costTier'] = 2;
	let latencyTier: ModelDefinition['latencyTier'] = 2;

	if (/(mini|haiku|flash|nano)/.test(lower)) {
		qualityTier = 'medium';
		costTier = 1;
		latencyTier = 1;
	}
	if (/(pro|sonnet)/.test(lower)) {
		qualityTier = 'high';
		costTier = 2;
		latencyTier = 2;
	}
	if (/(opus|gpt-5|ultra)/.test(lower)) {
		qualityTier = 'high';
		costTier = 3;
		latencyTier = 3;
	}

	const contextWindow = provider === 'gemini' ? 1_000_000 : provider === 'anthropic' ? 200_000 : 128_000;

	const pricingTable =
		provider === 'openai'
			? [{ in: 0.2, out: 0.8 }, { in: 1.0, out: 4.0 }, { in: 3.0, out: 12.0 }]
			: provider === 'anthropic'
				? [{ in: 0.8, out: 4.0 }, { in: 3.0, out: 15.0 }, { in: 15.0, out: 75.0 }]
				: [{ in: 0.1, out: 0.4 }, { in: 1.5, out: 6.0 }, { in: 3.0, out: 12.0 }];
	const pricing = pricingTable[costTier - 1] ?? pricingTable[1];

	return {
		provider,
		model,
		qualityTier,
		costTier,
		latencyTier,
		contextWindow,
		jsonReliability: qualityTier === 'high' ? 0.94 : qualityTier === 'medium' ? 0.9 : 0.85,
		inputUsdPer1M: pricing.in,
		outputUsdPer1M: pricing.out,
	};
}

function dedupeModels(models: ModelDefinition[]): ModelDefinition[] {
	const byId = new Map<string, ModelDefinition>();
	for (const model of models) {
		byId.set(modelId(model), model);
	}
	return Array.from(byId.values());
}

export function selectRoute(input: RouterInput): RouteDecision {
	const { policy, availableProviders, promptText, expectedOutputTokens } = input;
	const allowedSet =
		policy.allowedModelIds && policy.allowedModelIds.length > 0 ? new Set(policy.allowedModelIds) : undefined;
	const availableCatalog = MODEL_CATALOG.filter((entry) => availableProviders.has(entry.provider));
	let candidates: ModelDefinition[];

	if (allowedSet && allowedSet.size > 0) {
		const catalogAllowed = availableCatalog.filter((entry) => allowedSet.has(modelId(entry)));
		const customAllowed: ModelDefinition[] = [];
		for (const id of allowedSet) {
			const parsed = parseModelId(id);
			if (!parsed || !availableProviders.has(parsed.provider)) {
				continue;
			}
			if (!catalogAllowed.some((entry) => modelId(entry) === id)) {
				customAllowed.push(makeCustomModelDefinition(parsed.provider, parsed.model));
			}
		}
		candidates = dedupeModels([...catalogAllowed, ...customAllowed]);
	} else {
		candidates = TASK_DEFAULTS[policy.taskType]
			.map((candidate) => getModel(candidate.provider, candidate.model))
			.filter((candidate): candidate is ModelDefinition => candidate !== undefined)
			.filter((candidate) => availableProviders.has(candidate.provider));
	}

	if (candidates.length === 0 && !allowedSet) {
		throw new Error('No available providers. Configure at least one API key in credentials.');
	}

	if (candidates.length === 0 && allowedSet && allowedSet.size > 0) {
		throw new Error('No allowed models are available with current provider credentials.');
	}

	if (policy.providerPreference !== 'auto') {
		const forced = candidates.filter((candidate) => candidate.provider === policy.providerPreference);
		if (forced.length > 0) {
			candidates = forced;
		}
	}

	if (policy.minQualityTier) {
		const minRank = qualityRank(policy.minQualityTier);
		const filtered = candidates.filter((candidate) => qualityRank(candidate.qualityTier) >= minRank);
		if (filtered.length > 0) {
			candidates = filtered;
		}
	}

	if (policy.budgetUsdMax && policy.budgetUsdMax > 0) {
		const filtered = candidates.filter(
			(candidate) => estimatedCostUsd(candidate, promptText, expectedOutputTokens) <= policy.budgetUsdMax!,
		);
		if (filtered.length > 0) {
			candidates = filtered;
		}
	}

	if (policy.latencyMsMax && policy.latencyMsMax > 0) {
		const filtered = candidates.filter((candidate) => estimatedLatencyMs(candidate) <= policy.latencyMsMax!);
		if (filtered.length > 0) {
			candidates = filtered;
		}
	}

	const ranked = [...candidates].sort((a, b) => score(a, policy.priority) - score(b, policy.priority));
	const chosen = ranked[0];
	const fallbackPool = allowedSet && allowedSet.size > 0 ? candidates : availableCatalog;

	let fallback = ranked[1];
	if (!fallback && policy.fallbackModelTier !== 'strongest') {
		fallback = fallbackPool.filter(
			(entry) =>
				availableProviders.has(entry.provider) &&
				qualityRank(entry.qualityTier) > qualityRank(chosen.qualityTier) &&
				entry.contextWindow >= chosen.contextWindow,
		)
			.sort((a, b) => qualityRank(b.qualityTier) - qualityRank(a.qualityTier))[0];
	}

	if (policy.fallbackModelTier === 'strongest') {
		const strongest = fallbackPool.filter((entry) => availableProviders.has(entry.provider)).sort(
			(a, b) => qualityRank(b.qualityTier) - qualityRank(a.qualityTier) || b.jsonReliability - a.jsonReliability,
		)[0];
		if (strongest && modelId(strongest) !== modelId(chosen)) {
			fallback = strongest;
		}
	}

	return { chosen, fallback };
}
