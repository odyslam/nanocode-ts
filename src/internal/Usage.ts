import type * as Contracts from '../Contracts.ts'

export type AgentDirectoryEntry = AgentSummary &
  Pick<Contracts.AgentDirectoryEntry, 'can_manage' | 'can_message' | 'resuming'>

export type AgentSummary = Omit<Contracts.AgentSummary, 'usage'> & {
  usage?: Omit<Contracts.AgentUsage, 'cost_usd'> & { cost_usd?: number | string }
}

export function agent<T extends AgentSummary>(value: T): agent.ReturnType<T> {
  const { usage, ...summary } = value
  if (usage === undefined) return summary

  const { cost_usd: cost, ...counts } = usage
  if (cost === undefined) return { ...summary, usage: counts }

  const amount = typeof cost === 'string' && /^\d+(?:\.\d*)?$/.test(cost) ? Number(cost) : cost
  if (typeof amount !== 'number' || !Number.isFinite(amount) || amount < 0)
    throw new TypeError('Usage.agent: cost_usd must be a non-negative USD amount')

  return { ...summary, usage: { ...usage, cost_usd: amount } }
}

export declare namespace agent {
  type ReturnType<T extends AgentSummary> = Omit<T, 'usage'> & Pick<Contracts.AgentSummary, 'usage'>
}
