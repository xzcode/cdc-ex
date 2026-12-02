export type Locale = 'en' | 'zh'
export type View = 'overview' | 'tasks' | 'connections' | 'audit' | 'operations'
export type Connection = { id: string; name: string; type: string; options: Record<string, string>; configuredSecrets?: string[]; updated?: string | number }
export type Mapping = { rename: Record<string, string>; conversions: Record<string, string>; exclude: string[] }
export type Task = {
  id: string; name: string; sourceConnectionId: string; sinkConnectionId: string;
  nextRetryAt?: number | null; requiresServiceRestart?: boolean; definitionRevision?: string; definitionEditable?: boolean; limits?: {journalBytes:number;journalEvents:number;batchSize:number;maxFailures:number};
  snapshotMode: string; group?: string; sourceResource?: string; sinkResource?: string; sourceOverrides?: Record<string,string>; sinkOverrides?: Record<string,string>; mapping: Mapping; state: string; error?: string; updated?: string | number;
  health?: { state: string; retries?: number; lastProgressMillis?: number; sourceTimeMillis?: number; errorCode?: string; capturedPerSecond?: number | null; deliveredPerSecond?: number | null; rateWindowMillis?: number | null; lastDeliveryDelayMillis?: number | null; journal?: { total: number; pending: number; bytes: number; acknowledged: number } }
}
export type Inspection = { identity: string; fields: Record<string, string>; keyFields: string[]; details: Record<string, unknown> }
export type Audit = { timestamp: string | number; action: string; resource: string; result: string }
export type ConnectorCaps = { sourceModes?: string[]; sinkModes?: string[]; types?: string[]; limits?: string[]; [key: string]: unknown }
export type ConnectionField = { key: string; label: string; placeholder?: string; secret?: boolean; choices?: string[]; full?: boolean; required?: boolean }
export type MappingRow = { source: string; target: string; conversion: string; excluded: boolean }

export type BatchResult = { id: string; outcome: string; code?: string }
export type Api = <T>(path:string, method?:string, body?:unknown, timeout?:number)=>Promise<T>

export type RecoveryPolicy = {enabled:boolean;maxAttempts:number;initialDelaySeconds:number}
export type RecoveryStatus = {policy:RecoveryPolicy;attemptsUsed:number;nextRetryAt:number|null}
export type MonitorPoint = {at:number;capturedPerSecond:number|null;deliveredPerSecond:number|null;pending:number|null;lastDeliveryDelayMillis:number|null;active:number;sampled:number;sampleCount:number;complete:boolean}
export type MonitorHistory = {from:number;to:number;bucketMillis:number;intervalSeconds:number;retentionDays:number;collectionStatus:string;points:MonitorPoint[]}
export type OperationalAlert = {id:number;taskId:string;condition:string;code:string;openedAt:number;lastSeenAt:number;acknowledgedAt:number|null;closedAt:number|null}
export type OperationalAlerts = {total:number;items:OperationalAlert[]}

export type NotificationDelivery = {id:number;eventId:string;alertId:number;channel:string;taskId:string;condition:string;code:string;openedAt:number;status:string;attempts:number;updatedAt:number;error:string|null}
export type NotificationStatus = {channels:string[];counts:Record<string,number>;recent:NotificationDelivery[];workerStatus:string}

export type StructureColumn={name:string;type:string;nullable:boolean;collation:string|null}
export type StructureShape={columns:StructureColumn[];keys:string[]}
export type StructurePlan={taskId:string;revision:string;status:'MISSING'|'MATCHED'|'DIFFERENT';canCreate:boolean;sourceType:string;targetType:string;namespace:string;table:string;sql:string;desired:StructureShape;actual:StructureShape|null;differences:{field:string;kind:string;expected:string|null;actual:string|null}[];warnings:string[]}
