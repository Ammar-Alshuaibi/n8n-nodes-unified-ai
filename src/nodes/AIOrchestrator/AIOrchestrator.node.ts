import type {
	IDataObject,
	IExecuteFunctions,
	INodeExecutionData,
	INodeType,
	INodeTypeDescription,
} from 'n8n-workflow';
import { createCacheStore } from '../../lib/cache';
import { repairJsonWithModel, parseAndValidateJson } from '../../lib/jsonReliability';
import { emitLog, type LogConfig } from '../../lib/observability';
import { MODEL_CATALOG } from '../../lib/providerCatalog';
import { createProviderAdapters } from '../../lib/providers/factory';
import { selectRoute } from '../../lib/router';
import type {
	CacheStore,
	ChatMessage,
	LogEvent,
	NodeMode,
	ProviderAdapter,
	ProviderAuth,
	ProviderFamily,
	ProviderResult,
	RoutingPolicy,
	TaskType,
	UsageNormalized,
} from '../../lib/types';
import { buildTraceId, coerceJsonObject, hashObject, isLikelyPii, nowIso, toErrorMessage } from '../../lib/utils';

const cacheStorePool = new Map<string, Promise<CacheStore>>();
const DEFAULT_BINARY_MAX_KB = 512;
const DEFAULT_BINARY_TEXT_CHARS = 16_000;
const DEFAULT_BINARY_BASE64_CHARS = 12_000;
const MODEL_RANGE_OPTIONS = MODEL_CATALOG.map((entry) => ({
	name: `${entry.provider.toUpperCase()} - ${entry.model}`,
	value: `${entry.provider}:${entry.model}`,
}));

type TaskInputSource = 'json' | 'binary' | 'jsonAndBinary';
type BinaryParseStrategy = 'auto' | 'text' | 'base64' | 'metadataOnly';

interface PreparedBinaryInput {
	metadata: IDataObject;
	contentMode: 'text' | 'base64' | 'none';
	content?: string;
	truncated: boolean;
	contentDigest?: string;
}

function combineUsage(results: ProviderResult[]): UsageNormalized {
	return results.reduce<UsageNormalized>(
		(acc, result) => ({
			inputTokens: acc.inputTokens + result.usage.inputTokens,
			outputTokens: acc.outputTokens + result.usage.outputTokens,
			costUsd: Number((acc.costUsd + result.usage.costUsd).toFixed(6)),
			latencyMs: acc.latencyMs + result.usage.latencyMs,
		}),
		{ inputTokens: 0, outputTokens: 0, costUsd: 0, latencyMs: 0 },
	);
}

function buildTaskPrompt(
	taskType: TaskType,
	instructions: string,
	context: IDataObject,
	data: IDataObject,
	schema?: IDataObject,
	binaryInput?: PreparedBinaryInput,
): string {
	const sections = [
		`Task Type: ${taskType}`,
		`Instructions:\n${instructions}`,
		`Context JSON:\n${JSON.stringify(context)}`,
		`Data JSON:\n${JSON.stringify(data)}`,
	];

	if (binaryInput) {
		sections.push(`Binary Metadata:\n${JSON.stringify(binaryInput.metadata)}`);
		if (binaryInput.content && binaryInput.contentMode === 'text') {
			sections.push(`Binary Text Extract:\n${binaryInput.content}`);
		} else if (binaryInput.content && binaryInput.contentMode === 'base64') {
			sections.push(`Binary Base64 Extract:\n${binaryInput.content}`);
		}
	}

	if (schema && Object.keys(schema).length > 0) {
		sections.push(`Output JSON Schema:\n${JSON.stringify(schema)}`);
		sections.push('Return only JSON matching the schema exactly.');
	}

	return sections.join('\n\n');
}

function toProviderMap(adapters: ProviderAdapter[]): Map<ProviderFamily, ProviderAdapter> {
	const map = new Map<ProviderFamily, ProviderAdapter>();
	for (const adapter of adapters) {
		if (adapter.canUse()) {
			map.set(adapter.family, adapter);
		}
	}
	return map;
}

function getAvailableProviders(adapters: ProviderAdapter[]): Set<ProviderFamily> {
	return new Set(adapters.filter((adapter) => adapter.canUse()).map((adapter) => adapter.family));
}

async function resolveCacheStore(cacheOptions: {
	backend: 'memory' | 'redis' | 'postgres' | 'sqlite';
	maxEntries: number;
	redisUrl?: string;
	postgresDsn?: string;
	postgresTable?: string;
	sqlitePath?: string;
}): Promise<CacheStore> {
	const key = JSON.stringify(cacheOptions);
	if (!cacheStorePool.has(key)) {
		cacheStorePool.set(key, createCacheStore(cacheOptions));
	}
	return cacheStorePool.get(key)!;
}

function normalizeNumber(value: unknown, fallback: number): number {
	const parsed = Number(value);
	return Number.isFinite(parsed) ? parsed : fallback;
}

function inferProviderFromModelName(
	modelName: string,
	providerPreference: RoutingPolicy['providerPreference'],
): ProviderFamily {
	const normalized = modelName.toLowerCase();
	if (normalized.startsWith('gemini')) return 'gemini';
	if (normalized.startsWith('claude')) return 'anthropic';
	if (normalized.startsWith('gpt') || normalized.startsWith('o1') || normalized.startsWith('o3') || normalized.startsWith('o4')) {
		return 'openai';
	}
	if (providerPreference !== 'auto') {
		return providerPreference;
	}
	return 'openai';
}

function isTextLikeBinary(mimeType: string, fileName: string): boolean {
	const knownTextMimes = new Set([
		'application/json',
		'application/xml',
		'application/x-yaml',
		'application/yaml',
		'application/csv',
		'text/csv',
		'application/javascript',
	]);

	if (mimeType.startsWith('text/')) {
		return true;
	}
	if (knownTextMimes.has(mimeType)) {
		return true;
	}
	return /\.(txt|md|csv|json|xml|yaml|yml|log|tsv)$/i.test(fileName);
}

function trimToLength(value: string, maxChars: number): { value: string; truncated: boolean } {
	if (value.length <= maxChars) {
		return { value, truncated: false };
	}
	return { value: value.slice(0, maxChars), truncated: true };
}

async function prepareBinaryInput(
	context: IExecuteFunctions,
	itemIndex: number,
	item: INodeExecutionData,
	options: {
		binaryProperty: string;
		parseStrategy: BinaryParseStrategy;
		maxBinaryKb: number;
		maxBinaryTextChars: number;
		maxBinaryBase64Chars: number;
	},
): Promise<PreparedBinaryInput> {
	const binaryEntry = item.binary?.[options.binaryProperty];
	if (!binaryEntry) {
		throw new Error(
			`Binary property "${options.binaryProperty}" not found. Add a file to item.binary.${options.binaryProperty} or change Binary Property.`,
		);
	}

	const fullBuffer = await context.helpers.getBinaryDataBuffer(itemIndex, options.binaryProperty);
	const maxBytes = Math.max(1, Math.floor(options.maxBinaryKb * 1024));
	const clippedBuffer = fullBuffer.length > maxBytes ? fullBuffer.subarray(0, maxBytes) : fullBuffer;
	const wasByteTruncated = fullBuffer.length > clippedBuffer.length;

	const mimeType = String(binaryEntry.mimeType || 'application/octet-stream');
	const fileName = String(binaryEntry.fileName || '');
	const textLike = isTextLikeBinary(mimeType, fileName);
	const forcedText = options.parseStrategy === 'text';
	const forcedBase64 = options.parseStrategy === 'base64';
	const metadataOnly = options.parseStrategy === 'metadataOnly';

	const metadata: IDataObject = {
		property: options.binaryProperty,
		fileName,
		fileExtension: String(binaryEntry.fileExtension || ''),
		mimeType,
		fileSizeBytes: normalizeNumber(binaryEntry.fileSize, fullBuffer.length),
		processedBytes: clippedBuffer.length,
		textLike,
	};

	if (metadataOnly) {
		return {
			metadata,
			contentMode: 'none',
			truncated: wasByteTruncated,
		};
	}

	if (forcedText || (options.parseStrategy === 'auto' && textLike)) {
		const decoded = clippedBuffer.toString('utf8').replace(/\u0000/g, '');
		const trimmed = trimToLength(decoded, Math.max(256, Math.floor(options.maxBinaryTextChars)));
		return {
			metadata,
			contentMode: 'text',
			content: trimmed.value,
			truncated: wasByteTruncated || trimmed.truncated,
			contentDigest: hashObject([trimmed.value]),
		};
	}

	if (forcedBase64 || options.parseStrategy === 'auto') {
		const encoded = clippedBuffer.toString('base64');
		const trimmed = trimToLength(encoded, Math.max(256, Math.floor(options.maxBinaryBase64Chars)));
		return {
			metadata,
			contentMode: 'base64',
			content: trimmed.value,
			truncated: wasByteTruncated || trimmed.truncated,
			contentDigest: hashObject([trimmed.value]),
		};
	}

	return {
		metadata,
		contentMode: 'none',
		truncated: wasByteTruncated,
	};
}

function buildCacheKey(input: {
	providerFamily: ProviderFamily | 'any';
	taskType: TaskType;
	instructions: string;
	context: IDataObject;
	schema?: IDataObject;
	data: IDataObject;
	temperature: number;
	topP: number;
	toolConfig: IDataObject;
}): string {
	return hashObject([
		input.providerFamily,
		input.taskType,
		input.instructions,
		input.context,
		input.schema || {},
		input.data,
		input.temperature,
		input.topP,
		input.toolConfig,
	]);
}

async function runJsonReliabilityLoop(params: {
	adapter: ProviderAdapter;
	fallbackAdapter?: ProviderAdapter;
	prompt: string;
	systemPrompt: string;
	schema: IDataObject;
	chosenModel: string;
	fallbackModel?: string;
	temperature: number;
	topP: number;
	maxOutputTokens: number;
	traceId: string;
	maxRetries: number;
}): Promise<{
	success: boolean;
	parsed?: IDataObject;
	attempts: ProviderResult[];
	retryReasons: string[];
	schemaErrors: string[];
	lastRaw?: IDataObject;
	modelUsed?: { provider: ProviderFamily; model: string };
}> {
	const attempts: ProviderResult[] = [];
	const retryReasons: string[] = [];
	let schemaErrors: string[] = [];

	const first = await params.adapter.generateJson({
		schema: params.schema,
		systemPrompt: params.systemPrompt,
		prompt: params.prompt,
		model: params.chosenModel,
		temperature: params.temperature,
		topP: params.topP,
		maxOutputTokens: params.maxOutputTokens,
		traceId: params.traceId,
	});
	attempts.push(first);

	const firstValidation = parseAndValidateJson(first.text, params.schema);
	if (firstValidation.ok && firstValidation.parsed) {
		return {
			success: true,
			parsed: firstValidation.parsed,
			attempts,
			retryReasons,
			schemaErrors: [],
			lastRaw: first.raw,
			modelUsed: { provider: first.provider, model: first.model },
		};
	}

	schemaErrors = firstValidation.errors;
	retryReasons.push(`initial-validation-failed: ${firstValidation.errors.join('; ')}`);

	if (params.maxRetries >= 1) {
		const repaired = await repairJsonWithModel(
			params.adapter,
			first,
			params.schema,
			firstValidation.errors,
			params.chosenModel,
			params.traceId,
		);
		attempts.push(repaired);

		const repairValidation = parseAndValidateJson(repaired.text, params.schema);
		if (repairValidation.ok && repairValidation.parsed) {
			return {
				success: true,
				parsed: repairValidation.parsed,
				attempts,
				retryReasons,
				schemaErrors: [],
				lastRaw: repaired.raw,
				modelUsed: { provider: repaired.provider, model: repaired.model },
			};
		}
		schemaErrors = repairValidation.errors;
		retryReasons.push(`repair-validation-failed: ${repairValidation.errors.join('; ')}`);
	}

	if (params.maxRetries >= 2 && params.fallbackAdapter && params.fallbackModel) {
		const fallback = await params.fallbackAdapter.generateJson({
			schema: params.schema,
			systemPrompt: params.systemPrompt,
			prompt: params.prompt,
			model: params.fallbackModel,
			temperature: 0,
			topP: params.topP,
			maxOutputTokens: params.maxOutputTokens,
			traceId: params.traceId,
		});
		attempts.push(fallback);

		const fallbackValidation = parseAndValidateJson(fallback.text, params.schema);
		if (fallbackValidation.ok && fallbackValidation.parsed) {
			return {
				success: true,
				parsed: fallbackValidation.parsed,
				attempts,
				retryReasons,
				schemaErrors: [],
				lastRaw: fallback.raw,
				modelUsed: { provider: fallback.provider, model: fallback.model },
			};
		}
		schemaErrors = fallbackValidation.errors;
		retryReasons.push(`fallback-validation-failed: ${fallbackValidation.errors.join('; ')}`);
	}

	return {
		success: false,
		attempts,
		retryReasons,
		schemaErrors,
		lastRaw: attempts[attempts.length - 1]?.raw,
		modelUsed:
			attempts.length > 0
				? { provider: attempts[attempts.length - 1].provider, model: attempts[attempts.length - 1].model }
				: undefined,
	};
}

async function logExecution(config: LogConfig, event: LogEvent): Promise<void> {
	try {
		await emitLog(config, event);
	} catch {
		// Never fail node execution due to logging transport issues.
	}
}

export class AIOrchestrator implements INodeType {
	description: INodeTypeDescription = {
		displayName: 'Unified AI',
		name: 'unifiedAi',
		icon: 'file:ai-orchestrator.svg',
		group: ['transform'],
		version: 1,
		subtitle: '={{$parameter["mode"] + ": " + $parameter["taskType"]}}',
		description:
			'Multi-provider AI routing with deterministic JSON output, schema validation, cost/latency optimization, retries, and caching across OpenAI, Anthropic, and Gemini.',
		defaults: {
			name: 'Unified AI',
		},
		inputs: ['main'],
		outputs: ['main', 'main'],
		outputNames: ['main', 'error'],
		credentials: [
			{
				name: 'aiOrchestratorApi',
				required: true,
			},
		],
		properties: [
			{
				displayName: 'Mode',
				name: 'mode',
				type: 'options',
				default: 'task',
				options: [
					{ name: 'Task', value: 'task' },
					{ name: 'Chat / Agent-lite', value: 'chat' },
				],
			},
			{
				displayName: 'Task Type',
				name: 'taskType',
				type: 'options',
				default: 'extraction',
				options: [
					{ name: 'Extraction', value: 'extraction' },
					{ name: 'Classification', value: 'classification' },
					{ name: 'Summarization', value: 'summarization' },
					{ name: 'Coding', value: 'coding' },
					{ name: 'Reasoning', value: 'reasoning' },
					{ name: 'Creative', value: 'creative' },
					{ name: 'Safety-Sensitive', value: 'safety-sensitive' },
				],
			},
			{
				displayName: 'Priority',
				name: 'priority',
				type: 'options',
				default: 'cost',
				options: [
					{ name: 'Cost', value: 'cost' },
					{ name: 'Latency', value: 'latency' },
					{ name: 'Quality', value: 'quality' },
				],
			},
			{
				displayName: 'Allowed Models',
				name: 'allowedModels',
				type: 'multiOptions',
				default: [],
				options: MODEL_RANGE_OPTIONS,
				description: 'Only selected models can be used. Leave empty to allow all catalog models.',
			},
			{
				displayName: 'Custom Allowed Models',
				name: 'customAllowedModels',
				type: 'string',
				default: '',
				placeholder: 'openai:gpt-5-mini\\ngemini:gemini-2.5-flash',
				description:
					'Optional comma/newline list of model IDs. Use provider:model or plain model name (provider auto-detected).',
			},
			{
				displayName: 'Instructions',
				name: 'instructions',
				type: 'string',
				typeOptions: {
					rows: 5,
				},
				default: '',
				required: true,
				displayOptions: {
					show: {
						mode: ['task'],
					},
				},
			},
			{
				displayName: 'Input Source',
				name: 'inputSource',
				type: 'options',
				default: 'json',
				options: [
					{ name: 'JSON', value: 'json' },
					{ name: 'Binary', value: 'binary' },
					{ name: 'JSON + Binary', value: 'jsonAndBinary' },
				],
				displayOptions: {
					show: {
						mode: ['task', 'chat'],
					},
				},
			},
			{
				displayName: 'Context (JSON)',
				name: 'context',
				type: 'json',
				default: '{}',
				displayOptions: {
					show: {
						mode: ['task'],
						inputSource: ['json', 'jsonAndBinary'],
					},
				},
			},
			{
				displayName: 'Data (JSON)',
				name: 'data',
				type: 'json',
				default: '{}',
				displayOptions: {
					show: {
						mode: ['task'],
						inputSource: ['json', 'jsonAndBinary'],
					},
				},
			},
			{
				displayName: 'Binary Property',
				name: 'binaryProperty',
				type: 'string',
				default: 'data',
				displayOptions: {
					show: {
						mode: ['task', 'chat'],
						inputSource: ['binary', 'jsonAndBinary'],
					},
				},
			},
			{
				displayName: 'Binary Parse Strategy',
				name: 'binaryParseStrategy',
				type: 'options',
				default: 'auto',
				options: [
					{ name: 'Auto (Text if possible, else Base64)', value: 'auto' },
					{ name: 'Force Text (UTF-8 decode)', value: 'text' },
					{ name: 'Force Base64', value: 'base64' },
					{ name: 'Metadata Only', value: 'metadataOnly' },
				],
				displayOptions: {
					show: {
						mode: ['task', 'chat'],
						inputSource: ['binary', 'jsonAndBinary'],
					},
				},
			},
			{
				displayName: 'Max Binary Size (KB)',
				name: 'maxBinaryKb',
				type: 'number',
				default: DEFAULT_BINARY_MAX_KB,
				typeOptions: {
					minValue: 1,
					maxValue: 10240,
				},
				displayOptions: {
					show: {
						mode: ['task', 'chat'],
						inputSource: ['binary', 'jsonAndBinary'],
					},
				},
			},
			{
				displayName: 'Max Binary Text Chars',
				name: 'maxBinaryTextChars',
				type: 'number',
				default: DEFAULT_BINARY_TEXT_CHARS,
				typeOptions: {
					minValue: 256,
					maxValue: 200000,
				},
				displayOptions: {
					show: {
						mode: ['task', 'chat'],
						inputSource: ['binary', 'jsonAndBinary'],
						binaryParseStrategy: ['auto', 'text'],
					},
				},
			},
			{
				displayName: 'Max Binary Base64 Chars',
				name: 'maxBinaryBase64Chars',
				type: 'number',
				default: DEFAULT_BINARY_BASE64_CHARS,
				typeOptions: {
					minValue: 256,
					maxValue: 200000,
				},
				displayOptions: {
					show: {
						mode: ['task', 'chat'],
						inputSource: ['binary', 'jsonAndBinary'],
						binaryParseStrategy: ['auto', 'base64'],
					},
				},
			},
			{
				displayName: 'Output Schema (JSON Schema)',
				name: 'outputSchema',
				type: 'json',
				default: '{}',
				description: 'Optional JSON Schema. If provided, the node enforces deterministic JSON output with retries.',
				displayOptions: {
					show: {
						mode: ['task'],
					},
				},
			},
			{
				displayName: 'System Prompt',
				name: 'chatSystemPrompt',
				type: 'string',
				typeOptions: {
					rows: 4,
				},
				default: 'You are a helpful assistant.',
				displayOptions: {
					show: {
						mode: ['chat'],
					},
				},
			},
			{
				displayName: 'User Message',
				name: 'chatMessage',
				type: 'string',
				typeOptions: {
					rows: 4,
				},
				default: '',
				required: true,
				displayOptions: {
					show: {
						mode: ['chat'],
					},
				},
			},
			{
				displayName: 'Session ID',
				name: 'chatSessionId',
				type: 'string',
				default: 'default',
				displayOptions: {
					show: {
						mode: ['chat'],
					},
				},
			},
			{
				displayName: 'Chat History (JSON Array)',
				name: 'chatHistory',
				type: 'json',
				default: '[]',
				displayOptions: {
					show: {
						mode: ['chat'],
					},
				},
				description: 'Optional list of prior messages: [{"role":"user|assistant","content":"..."}]',
			},
			{
				displayName: 'Model Options',
				name: 'modelOptions',
				type: 'collection',
				placeholder: 'Add Option',
				default: {},
				options: [
					{
						displayName: 'Provider Preference',
						name: 'providerPreference',
						type: 'options',
						default: 'auto',
						options: [
							{ name: 'Auto', value: 'auto' },
							{ name: 'OpenAI', value: 'openai' },
							{ name: 'Anthropic', value: 'anthropic' },
							{ name: 'Gemini', value: 'gemini' },
						],
					},
					{
						displayName: 'Temperature',
						name: 'temperature',
						type: 'number',
						default: 0,
						typeOptions: {
							minValue: 0,
							maxValue: 2,
							numberPrecision: 2,
						},
					},
					{
						displayName: 'Top P',
						name: 'topP',
						type: 'number',
						default: 1,
						typeOptions: {
							minValue: 0,
							maxValue: 1,
							numberPrecision: 2,
						},
					},
					{
						displayName: 'Max Output Tokens',
						name: 'maxOutputTokens',
						type: 'number',
						default: 1024,
						typeOptions: {
							minValue: 64,
							maxValue: 8192,
						},
					},
					{
						displayName: 'Minimum Quality Tier',
						name: 'minQualityTier',
						type: 'options',
						default: 'low',
						options: [
							{ name: 'Low', value: 'low' },
							{ name: 'Medium', value: 'medium' },
							{ name: 'High', value: 'high' },
						],
					},
					{
						displayName: 'Budget USD Max',
						name: 'budgetUsdMax',
						type: 'number',
						default: 0,
						description: '0 disables budget cap',
						typeOptions: {
							minValue: 0,
							numberPrecision: 6,
						},
					},
					{
						displayName: 'Latency Max (ms)',
						name: 'latencyMsMax',
						type: 'number',
						default: 0,
						description: '0 disables latency cap',
						typeOptions: {
							minValue: 0,
						},
					},
				],
			},
			{
				displayName: 'Reliability Options',
				name: 'reliabilityOptions',
				type: 'collection',
				placeholder: 'Add Option',
				default: {},
				displayOptions: {
					show: {
						mode: ['task'],
					},
				},
				options: [
					{
						displayName: 'Max Retries',
						name: 'maxRetries',
						type: 'number',
						default: 2,
						typeOptions: {
							minValue: 0,
							maxValue: 5,
						},
					},
					{
						displayName: 'Fallback Model Tier',
						name: 'fallbackModelTier',
						type: 'options',
						default: 'stronger',
						options: [
							{ name: 'Stronger', value: 'stronger' },
							{ name: 'Strongest', value: 'strongest' },
						],
					},
				],
			},
			{
				displayName: 'Cache Options',
				name: 'cacheOptions',
				type: 'collection',
				placeholder: 'Add Option',
				default: {},
				displayOptions: {
					show: {
						mode: ['task'],
					},
				},
				options: [
					{
						displayName: 'Enable Cache',
						name: 'enabled',
						type: 'boolean',
						default: true,
					},
					{
						displayName: 'Do Not Cache PII',
						name: 'denyPii',
						type: 'boolean',
						default: true,
						displayOptions: {
							show: {
								enabled: [true],
							},
						},
					},
					{
						displayName: 'Cache Backend',
						name: 'backend',
						type: 'options',
						default: 'memory',
						displayOptions: {
							show: {
								enabled: [true],
							},
						},
						options: [
							{ name: 'Memory', value: 'memory' },
							{ name: 'Redis', value: 'redis' },
							{ name: 'Postgres', value: 'postgres' },
							{ name: 'SQLite', value: 'sqlite' },
						],
					},
					{
						displayName: 'Cache TTL (seconds)',
						name: 'ttlSec',
						type: 'number',
						default: 3600,
						typeOptions: {
							minValue: 1,
						},
						displayOptions: {
							show: {
								enabled: [true],
							},
						},
					},
					{
						displayName: 'Cache Max Entries',
						name: 'maxEntries',
						type: 'number',
						default: 1000,
						typeOptions: {
							minValue: 10,
						},
						displayOptions: {
							show: {
								enabled: [true],
							},
						},
					},
					{
						displayName: 'Redis URL',
						name: 'redisUrl',
						type: 'string',
						default: '',
						displayOptions: {
							show: {
								enabled: [true],
								backend: ['redis'],
							},
						},
					},
					{
						displayName: 'Postgres DSN',
						name: 'postgresDsn',
						type: 'string',
						default: '',
						displayOptions: {
							show: {
								enabled: [true],
								backend: ['postgres'],
							},
						},
					},
					{
						displayName: 'Postgres Cache Table',
						name: 'postgresTable',
						type: 'string',
						default: 'ai_orchestrator_cache',
						displayOptions: {
							show: {
								enabled: [true],
								backend: ['postgres'],
							},
						},
					},
					{
						displayName: 'SQLite Path',
						name: 'sqlitePath',
						type: 'string',
						default: '/tmp/ai-orchestrator-cache.sqlite',
						displayOptions: {
							show: {
								enabled: [true],
								backend: ['sqlite'],
							},
						},
					},
				],
			},
			{
				displayName: 'Logging Options',
				name: 'loggingOptions',
				type: 'collection',
				placeholder: 'Add Option',
				default: {},
				options: [
					{
						displayName: 'Log Sink',
						name: 'sink',
						type: 'options',
						default: 'stdout',
						options: [
							{ name: 'None', value: 'none' },
							{ name: 'Stdout', value: 'stdout' },
							{ name: 'Webhook', value: 'webhook' },
							{ name: 'PostHog', value: 'posthog' },
							{ name: 'Postgres', value: 'postgres' },
						],
					},
					{
						displayName: 'Webhook URL',
						name: 'webhookUrl',
						type: 'string',
						default: '',
						displayOptions: {
							show: {
								sink: ['webhook'],
							},
						},
					},
					{
						displayName: 'PostHog Host',
						name: 'posthogHost',
						type: 'string',
						default: 'https://us.i.posthog.com',
						displayOptions: {
							show: {
								sink: ['posthog'],
							},
						},
					},
					{
						displayName: 'PostHog API Key',
						name: 'posthogApiKey',
						type: 'string',
						default: '',
						typeOptions: { password: true },
						displayOptions: {
							show: {
								sink: ['posthog'],
							},
						},
					},
					{
						displayName: 'PostHog Distinct ID',
						name: 'posthogDistinctId',
						type: 'string',
						default: '',
						displayOptions: {
							show: {
								sink: ['posthog'],
							},
						},
					},
					{
						displayName: 'Log Postgres DSN',
						name: 'postgresDsn',
						type: 'string',
						default: '',
						displayOptions: {
							show: {
								sink: ['postgres'],
							},
						},
					},
					{
						displayName: 'Log Postgres Table',
						name: 'postgresTable',
						type: 'string',
						default: 'ai_orchestrator_logs',
						displayOptions: {
							show: {
								sink: ['postgres'],
							},
						},
					},
				],
			},
			{
				displayName: 'Execution Options',
				name: 'executionOptions',
				type: 'collection',
				placeholder: 'Add Option',
				default: {},
				options: [
					{
						displayName: 'Trace ID',
						name: 'traceId',
						type: 'string',
						default: '',
						description: 'Optional trace ID. Leave empty to auto-generate per item.',
					},
				],
			},
		],
	};

	async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
		const items = this.getInputData();
		const successItems: INodeExecutionData[] = [];
		const errorItems: INodeExecutionData[] = [];
		const sessionMemory = new Map<string, ChatMessage[]>();

		const credentials = await this.getCredentials('aiOrchestratorApi');
		const auth: ProviderAuth = {
			openaiApiKey: String(credentials.openaiApiKey || ''),
			anthropicApiKey: String(credentials.anthropicApiKey || ''),
			geminiApiKey: String(credentials.geminiApiKey || ''),
			openaiBaseUrl: String(credentials.openaiBaseUrl || 'https://api.openai.com/v1'),
			anthropicBaseUrl: String(credentials.anthropicBaseUrl || 'https://api.anthropic.com/v1'),
			geminiBaseUrl: String(credentials.geminiBaseUrl || 'https://generativelanguage.googleapis.com/v1beta'),
		};

		const adapters = createProviderAdapters(auth);
		const providerMap = toProviderMap(adapters);
		const availableProviders = getAvailableProviders(adapters);

		if (availableProviders.size === 0) {
			for (let itemIndex = 0; itemIndex < items.length; itemIndex++) {
				errorItems.push({
					json: {
						error: 'No providers configured. Add at least one API key in AI Orchestrator credentials.',
						input: items[itemIndex].json,
					},
					pairedItem: { item: itemIndex },
				});
			}
			return [successItems, errorItems];
		}

		const workflowId = this.getWorkflow().id?.toString();
		const nodeId = this.getNode().id;

		for (let itemIndex = 0; itemIndex < items.length; itemIndex++) {
			const startedAt = Date.now();
			let traceId = '';
			let schemaErrors: string[] = [];
			let retryReasons: string[] = [];
			let retries = 0;
			let cacheHit = false;
			let providerUsed: ProviderFamily | undefined;
			let modelUsed: string | undefined;
			let itemSucceeded = false;
			let loggingOptions: IDataObject = {};
			let usage: UsageNormalized = {
				inputTokens: 0,
				outputTokens: 0,
				costUsd: 0,
				latencyMs: 0,
			};

			try {
				const mode = this.getNodeParameter('mode', itemIndex) as NodeMode;
				const executionOptions = coerceJsonObject(this.getNodeParameter('executionOptions', itemIndex, {}));
				const modelOptions = coerceJsonObject(this.getNodeParameter('modelOptions', itemIndex, {}));
				const reliabilityOptions = coerceJsonObject(this.getNodeParameter('reliabilityOptions', itemIndex, {}));
				const cacheOptions = coerceJsonObject(this.getNodeParameter('cacheOptions', itemIndex, {}));
				loggingOptions = coerceJsonObject(this.getNodeParameter('loggingOptions', itemIndex, {}));

				traceId = buildTraceId(String(executionOptions.traceId || ''));

				const taskType = this.getNodeParameter('taskType', itemIndex) as TaskType;
				const priority = this.getNodeParameter('priority', itemIndex) as RoutingPolicy['priority'];
				const providerPreferenceRaw = String(modelOptions.providerPreference || 'auto');
				const providerPreference: RoutingPolicy['providerPreference'] =
					providerPreferenceRaw === 'openai' ||
					providerPreferenceRaw === 'anthropic' ||
					providerPreferenceRaw === 'gemini'
						? providerPreferenceRaw
						: 'auto';
				const minQualityTierRaw = String(modelOptions.minQualityTier || 'low');
				const minQualityTier: RoutingPolicy['minQualityTier'] =
					minQualityTierRaw === 'medium' || minQualityTierRaw === 'high' ? minQualityTierRaw : 'low';
				const rawAllowedModels = this.getNodeParameter('allowedModels', itemIndex, []);
				const customAllowedModelsRaw = String(this.getNodeParameter('customAllowedModels', itemIndex, ''));
				const customAllowedModelIds = customAllowedModelsRaw
					.split(/[,\n]/)
					.map((entry) => entry.trim())
					.filter((entry) => entry !== '')
					.map((entry) => {
						if (entry.includes(':')) {
							return entry;
						}
						return `${inferProviderFromModelName(entry, providerPreference)}:${entry}`;
					});
				const allowedModelIds = Array.from(
					new Set(
						(Array.isArray(rawAllowedModels)
					? rawAllowedModels
					: Array.isArray(modelOptions.allowedModels)
						? modelOptions.allowedModels
						: []
				)
							.map((entry) => String(entry))
							.filter((entry) => entry.includes(':'))
							.concat(customAllowedModelIds),
					),
				);
				const budgetUsdMax = normalizeNumber(modelOptions.budgetUsdMax, 0);
				const latencyMsMax = normalizeNumber(modelOptions.latencyMsMax, 0);
				const fallbackModelTierRaw = String(reliabilityOptions.fallbackModelTier || 'stronger');
				const fallbackModelTier: RoutingPolicy['fallbackModelTier'] =
					fallbackModelTierRaw === 'strongest' ? 'strongest' : 'stronger';
				const temperature = normalizeNumber(modelOptions.temperature, 0);
				const topP = normalizeNumber(modelOptions.topP, 1);
				const maxOutputTokens = Math.max(64, Math.floor(normalizeNumber(modelOptions.maxOutputTokens, 1024)));
				const maxRetries = Math.max(0, Math.floor(normalizeNumber(reliabilityOptions.maxRetries, 2)));

				const routingPolicy: RoutingPolicy = {
					taskType,
					priority,
					providerPreference,
					fallbackModelTier,
					minQualityTier,
					budgetUsdMax: budgetUsdMax > 0 ? budgetUsdMax : undefined,
					latencyMsMax: latencyMsMax > 0 ? latencyMsMax : undefined,
					allowedModelIds: allowedModelIds.length > 0 ? allowedModelIds : undefined,
				};

				if (mode === 'chat') {
						const systemPrompt = String(this.getNodeParameter('chatSystemPrompt', itemIndex));
						const chatMessage = String(this.getNodeParameter('chatMessage', itemIndex));
						const inputSource = this.getNodeParameter('inputSource', itemIndex, 'json') as TaskInputSource;
						let preparedBinary: PreparedBinaryInput | undefined;
						if (inputSource === 'binary' || inputSource === 'jsonAndBinary') {
							const parseStrategy = this.getNodeParameter(
								'binaryParseStrategy',
								itemIndex,
								'auto',
							) as BinaryParseStrategy;
							preparedBinary = await prepareBinaryInput(this, itemIndex, items[itemIndex], {
								binaryProperty: String(this.getNodeParameter('binaryProperty', itemIndex, 'data')),
								parseStrategy,
								maxBinaryKb: normalizeNumber(
									this.getNodeParameter('maxBinaryKb', itemIndex, DEFAULT_BINARY_MAX_KB),
									DEFAULT_BINARY_MAX_KB,
								),
								maxBinaryTextChars: normalizeNumber(
									this.getNodeParameter('maxBinaryTextChars', itemIndex, DEFAULT_BINARY_TEXT_CHARS),
									DEFAULT_BINARY_TEXT_CHARS,
								),
								maxBinaryBase64Chars: normalizeNumber(
									this.getNodeParameter('maxBinaryBase64Chars', itemIndex, DEFAULT_BINARY_BASE64_CHARS),
									DEFAULT_BINARY_BASE64_CHARS,
								),
							});
						}
						const finalChatMessage = [chatMessage.trim()]
							.concat(
								preparedBinary
									? [
											`Binary Metadata:\n${JSON.stringify(preparedBinary.metadata)}`,
											preparedBinary.content && preparedBinary.contentMode === 'text'
												? `Binary Text Extract:\n${preparedBinary.content}`
												: '',
											preparedBinary.content && preparedBinary.contentMode === 'base64'
												? `Binary Base64 Extract:\n${preparedBinary.content}`
												: '',
										]
									: [],
							)
							.filter((part) => part !== '')
							.join('\n\n');
						const sessionId = String(this.getNodeParameter('chatSessionId', itemIndex, 'default'));
						const chatHistory = this.getNodeParameter('chatHistory', itemIndex, '[]');
						const history = (Array.isArray(chatHistory)
							? chatHistory
							: JSON.parse(String(chatHistory || '[]'))) as unknown[];
						const parsedHistory = history
							.filter((entry: unknown): entry is IDataObject => Boolean(entry) && typeof entry === 'object')
							.map((entry: IDataObject): ChatMessage | null => {
								const role = entry.role;
								const content = entry.content;
								if (
									(role === 'user' || role === 'assistant') &&
									typeof content === 'string' &&
									content.trim() !== ''
								) {
									return { role, content };
								}
								return null;
							})
							.filter((entry: ChatMessage | null): entry is ChatMessage => entry !== null);

					const memory = sessionMemory.get(sessionId) || [];
					const conversation = [...parsedHistory, ...memory];

					const promptText = buildTaskPrompt(
						taskType,
						finalChatMessage,
						{},
						preparedBinary ? { binary: preparedBinary.metadata } : {},
						undefined,
						preparedBinary,
					);
					const route = selectRoute({
						policy: routingPolicy,
						availableProviders,
						promptText,
						expectedOutputTokens: maxOutputTokens,
					});

					const adapter = providerMap.get(route.chosen.provider);
					if (!adapter) {
						throw new Error(`Provider adapter not available for ${route.chosen.provider}`);
					}

					const response = await adapter.generateText({
						systemPrompt,
						prompt: finalChatMessage,
						conversation,
						model: route.chosen.model,
						temperature,
						topP,
						maxOutputTokens,
						traceId,
					});

					providerUsed = response.provider;
					modelUsed = response.model;
					usage = response.usage;

							const nextMemory: ChatMessage[] = [
								...memory,
								{ role: 'user', content: finalChatMessage },
								{ role: 'assistant', content: response.text },
							];
							sessionMemory.set(sessionId, nextMemory);

					const output: IDataObject = {
						traceId,
						result: response.text,
						raw: response.raw,
						usage: response.usage,
						modelChosen: {
							provider: route.chosen.provider,
							model: route.chosen.model,
							fallback: route.fallback ? { provider: route.fallback.provider, model: route.fallback.model } : undefined,
						},
						retries: 0,
						cacheHit: false,
						conversationSize: nextMemory.length,
						inputSource,
						binary: preparedBinary?.metadata,
					};

						successItems.push({ json: output, pairedItem: { item: itemIndex } });
						itemSucceeded = true;
				} else {
					const instructions = String(this.getNodeParameter('instructions', itemIndex));
					const inputSource = this.getNodeParameter('inputSource', itemIndex, 'json') as TaskInputSource;
					const context =
						inputSource === 'binary'
							? {}
							: coerceJsonObject(this.getNodeParameter('context', itemIndex, '{}'));
					const data =
						inputSource === 'binary' ? {} : coerceJsonObject(this.getNodeParameter('data', itemIndex, '{}'));
					let preparedBinary: PreparedBinaryInput | undefined;

					if (inputSource === 'binary' || inputSource === 'jsonAndBinary') {
						const parseStrategy = this.getNodeParameter(
							'binaryParseStrategy',
							itemIndex,
							'auto',
						) as BinaryParseStrategy;
						preparedBinary = await prepareBinaryInput(this, itemIndex, items[itemIndex], {
							binaryProperty: String(this.getNodeParameter('binaryProperty', itemIndex, 'data')),
							parseStrategy,
							maxBinaryKb: normalizeNumber(
								this.getNodeParameter('maxBinaryKb', itemIndex, DEFAULT_BINARY_MAX_KB),
								DEFAULT_BINARY_MAX_KB,
							),
							maxBinaryTextChars: normalizeNumber(
								this.getNodeParameter('maxBinaryTextChars', itemIndex, DEFAULT_BINARY_TEXT_CHARS),
								DEFAULT_BINARY_TEXT_CHARS,
							),
							maxBinaryBase64Chars: normalizeNumber(
								this.getNodeParameter('maxBinaryBase64Chars', itemIndex, DEFAULT_BINARY_BASE64_CHARS),
								DEFAULT_BINARY_BASE64_CHARS,
							),
						});
					}

					const effectiveData: IDataObject =
						inputSource === 'binary'
							? { binary: preparedBinary?.metadata || {} }
							: inputSource === 'jsonAndBinary'
								? { ...data, _binary: preparedBinary?.metadata || {} }
								: data;
					const schema = coerceJsonObject(this.getNodeParameter('outputSchema', itemIndex, '{}'));
					const hasSchema = Object.keys(schema).length > 0;

					const systemPrompt = hasSchema
						? 'You are a deterministic workflow engine. Follow instructions exactly and return only strict JSON matching schema.'
						: 'You are a deterministic workflow engine. Follow instructions exactly and return concise output.';

					const prompt = buildTaskPrompt(
						taskType,
						instructions,
						context,
						effectiveData,
						hasSchema ? schema : undefined,
						preparedBinary,
					);
					const route = selectRoute({
						policy: routingPolicy,
						availableProviders,
						promptText: prompt,
						expectedOutputTokens: maxOutputTokens,
					});

					const primaryAdapter = providerMap.get(route.chosen.provider);
					if (!primaryAdapter) {
						throw new Error(`Provider adapter not available for ${route.chosen.provider}`);
					}
					const fallbackAdapter = route.fallback ? providerMap.get(route.fallback.provider) : undefined;

					const cacheEnabled = cacheOptions.enabled === undefined ? true : Boolean(cacheOptions.enabled);
					const cacheDenyPii = cacheOptions.denyPii === undefined ? true : Boolean(cacheOptions.denyPii);
					const cacheBackendRaw = String(cacheOptions.backend || 'memory');
					const cacheBackend: 'memory' | 'redis' | 'postgres' | 'sqlite' =
						cacheBackendRaw === 'redis' ||
						cacheBackendRaw === 'postgres' ||
						cacheBackendRaw === 'sqlite'
							? cacheBackendRaw
							: 'memory';
					const cacheTtlSec = Math.max(1, Math.floor(normalizeNumber(cacheOptions.ttlSec, 3600)));
					const cacheMaxEntries = Math.max(10, Math.floor(normalizeNumber(cacheOptions.maxEntries, 1000)));
					const cacheRedisUrl = String(cacheOptions.redisUrl || '');
					const cachePostgresDsn = String(cacheOptions.postgresDsn || '');
					const cachePostgresTable = String(cacheOptions.postgresTable || 'ai_orchestrator_cache');
					const cacheSqlitePath = String(cacheOptions.sqlitePath || '/tmp/ai-orchestrator-cache.sqlite');

					const cacheKey = buildCacheKey({
						providerFamily: providerPreference === 'auto' ? 'any' : providerPreference,
						taskType,
						instructions,
						context,
						schema: hasSchema ? schema : undefined,
						data: effectiveData,
						temperature,
						topP,
						toolConfig: {
							inputSource,
							binaryDigest: preparedBinary?.contentDigest || '',
							allowedModels: allowedModelIds,
						},
					});

					const cacheInputPayload = JSON.stringify({
						taskType,
						instructions,
						context,
						data: effectiveData,
						schema,
						temperature,
						topP,
						binaryContent: preparedBinary?.content || '',
					});
					const canCache = cacheEnabled && !(cacheDenyPii && isLikelyPii(cacheInputPayload));

					if (canCache) {
						const cacheStore = await resolveCacheStore({
							backend: cacheBackend,
							maxEntries: cacheMaxEntries,
							redisUrl: cacheRedisUrl || undefined,
							postgresDsn: cachePostgresDsn || undefined,
							postgresTable: cachePostgresTable,
							sqlitePath: cacheSqlitePath,
						});

						const cached = await cacheStore.get(cacheKey);
						if (cached) {
							cacheHit = true;
							successItems.push({
								json: {
									...cached,
									traceId,
									cacheHit: true,
								},
								pairedItem: { item: itemIndex },
							});
							itemSucceeded = true;
							const cachedUsage = (cached.usage || {}) as IDataObject;
							usage = {
								inputTokens: Number(cachedUsage.inputTokens || 0),
								outputTokens: Number(cachedUsage.outputTokens || 0),
								costUsd: Number(cachedUsage.costUsd || 0),
								latencyMs: Number(cachedUsage.latencyMs || 0),
							};
							const cachedModel = (cached.modelChosen || {}) as IDataObject;
							providerUsed = (cachedModel.provider as ProviderFamily) || route.chosen.provider;
							modelUsed = String(cachedModel.model || route.chosen.model);
							continue;
						}
					}

					if (hasSchema) {
						const loopResult = await runJsonReliabilityLoop({
							adapter: primaryAdapter,
							fallbackAdapter,
							prompt,
							systemPrompt,
							schema,
							chosenModel: route.chosen.model,
							fallbackModel: route.fallback?.model,
							temperature,
							topP,
							maxOutputTokens,
							traceId,
							maxRetries,
						});

						retries = Math.max(0, loopResult.attempts.length - 1);
						retryReasons = loopResult.retryReasons;
						schemaErrors = loopResult.schemaErrors;
						usage = combineUsage(loopResult.attempts);
						providerUsed = loopResult.modelUsed?.provider || route.chosen.provider;
						modelUsed = loopResult.modelUsed?.model || route.chosen.model;

						if (!loopResult.success || !loopResult.parsed) {
							errorItems.push({
								json: {
									traceId,
									status: 'dead-letter',
									input: {
										taskType,
										instructions,
										inputSource,
										context,
										data: effectiveData,
										binary: preparedBinary?.metadata,
										outputSchema: schema,
									},
									errors: [...retryReasons, ...schemaErrors],
									raw: loopResult.lastRaw || {},
									modelChosen: {
										chosen: { provider: route.chosen.provider, model: route.chosen.model },
										fallback: route.fallback
											? { provider: route.fallback.provider, model: route.fallback.model }
											: undefined,
									},
									retries,
									cacheHit: false,
									usage,
								},
								pairedItem: { item: itemIndex },
							});
						} else {
							const payload: IDataObject = {
								traceId,
								result: loopResult.parsed,
								raw: loopResult.lastRaw || {},
								usage,
								inputSource,
								binary: preparedBinary?.metadata,
								modelChosen: {
									provider: providerUsed,
									model: modelUsed,
									fallback: route.fallback ? { provider: route.fallback.provider, model: route.fallback.model } : undefined,
								},
								retries,
								cacheHit: false,
								schemaValidationErrors: schemaErrors,
							};

							if (canCache) {
								const cacheStore = await resolveCacheStore({
									backend: cacheBackend,
									maxEntries: cacheMaxEntries,
									redisUrl: cacheRedisUrl || undefined,
									postgresDsn: cachePostgresDsn || undefined,
									postgresTable: cachePostgresTable,
									sqlitePath: cacheSqlitePath,
								});
								await cacheStore.set(cacheKey, payload, cacheTtlSec);
							}

							successItems.push({ json: payload, pairedItem: { item: itemIndex } });
							itemSucceeded = true;
						}
					} else {
						const response = await primaryAdapter.generateText({
							systemPrompt,
							prompt,
							model: route.chosen.model,
							temperature,
							topP,
							maxOutputTokens,
							traceId,
						});
						usage = response.usage;
						providerUsed = response.provider;
						modelUsed = response.model;

						const payload: IDataObject = {
							traceId,
							result: response.text,
							raw: response.raw,
							usage,
							inputSource,
							binary: preparedBinary?.metadata,
							modelChosen: {
								provider: response.provider,
								model: response.model,
								fallback: route.fallback ? { provider: route.fallback.provider, model: route.fallback.model } : undefined,
							},
							retries: 0,
							cacheHit: false,
						};

						if (canCache) {
							const cacheStore = await resolveCacheStore({
								backend: cacheBackend,
								maxEntries: cacheMaxEntries,
								redisUrl: cacheRedisUrl || undefined,
								postgresDsn: cachePostgresDsn || undefined,
								postgresTable: cachePostgresTable,
								sqlitePath: cacheSqlitePath,
							});
							await cacheStore.set(cacheKey, payload, cacheTtlSec);
						}

						successItems.push({ json: payload, pairedItem: { item: itemIndex } });
						itemSucceeded = true;
					}
				}
			} catch (error) {
				errorItems.push({
					json: {
						traceId: traceId || buildTraceId(),
						status: 'dead-letter',
						input: items[itemIndex].json,
						errors: [toErrorMessage(error)],
						raw: {},
						retries,
						cacheHit,
						usage,
					},
					pairedItem: { item: itemIndex },
				});
			} finally {
				const logSinkRaw = String(loggingOptions.sink || 'stdout');
				const logSink: LogConfig['sink'] =
					logSinkRaw === 'none' ||
					logSinkRaw === 'webhook' ||
					logSinkRaw === 'posthog' ||
					logSinkRaw === 'postgres'
						? logSinkRaw
						: 'stdout';
				const logEvent: LogEvent = {
					traceId: traceId || buildTraceId(),
					workflowId,
					nodeId,
					provider: providerUsed,
					model: modelUsed,
					latencyMs: Date.now() - startedAt,
					inputTokens: usage.inputTokens,
					outputTokens: usage.outputTokens,
					costUsd: usage.costUsd,
					cacheHit,
						retries,
						retryReasons,
						schemaValidationErrors: schemaErrors,
						status: itemSucceeded ? 'success' : 'dead-letter',
						timestamp: nowIso(),
					};

				await logExecution(
					{
						sink: logSink,
						webhookUrl: String(loggingOptions.webhookUrl || '') || undefined,
						posthogApiKey: String(loggingOptions.posthogApiKey || '') || undefined,
						posthogHost: String(loggingOptions.posthogHost || 'https://us.i.posthog.com'),
						posthogDistinctId: String(loggingOptions.posthogDistinctId || '') || undefined,
						postgresDsn: String(loggingOptions.postgresDsn || '') || undefined,
						postgresTable: String(loggingOptions.postgresTable || 'ai_orchestrator_logs'),
					},
					logEvent,
				);
			}
		}

		return [successItems, errorItems];
	}
}
