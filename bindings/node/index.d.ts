export type Field = string | number | boolean | null | Field[] | { [name: string]: Field }
export interface FeedEvent {
  eventType: string
  eventSymbol?: string
  [field: string]: Field | undefined
}
export interface PackedGroup {
  eventType: string
  length: number
  /** Numeric fields in row-major order. */
  fields: string[]
  values: Float64Array
  /** Remaining columns in row order, including mixed and nullable fields. */
  columns: Record<string, Field[] | undefined>
}
export interface FeedOptions {
  url: string
  token?: string
  contract?: 'AUTO' | 'HISTORY' | 'TICKER' | 'STREAM'
  subscriptions: readonly { type: string, symbol: string, fromTime?: number, source?: string }[]
  fields?: Record<string, readonly string[]>
  maxPending?: number
}
export interface Feed { close(): void }
type Failure = (error: Error) => void
export function openFeed(options: FeedOptions & { mode?: 'batch' }, onData: (events: FeedEvent[]) => void, onError: Failure): Feed
export function openFeed(options: FeedOptions & { mode: 'single' }, onData: (event: FeedEvent) => void, onError: Failure): Feed
export function openFeed(options: FeedOptions & { mode: 'packed' | 'shared' }, onData: (group: PackedGroup) => void, onError: Failure): Feed

export type SessionCommand =
  | { id: number, contract: NonNullable<FeedOptions['contract']>, fields?: FeedOptions['fields'] }
  | { id: number, add?: FeedOptions['subscriptions'], remove?: FeedOptions['subscriptions'] }
  | { id: number, close: true }
export interface Session extends Feed {
  command(change: SessionCommand): void
}
export function openSession(
  options: { url: string, token: string, keepalive: number, maxPending?: number },
  receive: (...args: [signal: string] | [id: number, events: FeedEvent[]]) => void,
  fail: Failure,
): Session
