import { apiV1Get } from '@/services/client'

import type { IResponse } from '../types'

export interface AdminSnapshot {
  operationID: string
  userID: number
  username?: string
  imageLink: string
  sourceJobName?: string
  sourcePodName?: string
  sourceContainerName?: string
  sourceNodeName?: string
  trigger?: string
  stage?: string
  status: string
  exitCode?: number
  terminationReason?: string
  failureCode?: string
  failureMessage?: string
  pushAttempts: number
  size: number
  imageDigest?: string
  capturedAt?: string
  completedAt?: string
  createdAt: string
  updatedAt: string
}

export interface AdminSnapshotPage {
  items: AdminSnapshot[]
  total: number
  page: number
  pageSize: number
}

export interface SnapshotAgent {
  nodeName: string
  agentVersion: string
  mode: string
  lastHeartbeatAt: string
  online: boolean
}

export const apiAdminGetSnapshots = (page = 1, pageSize = 20) =>
  apiV1Get<IResponse<AdminSnapshotPage>>(`admin/snapshots?page=${page}&pageSize=${pageSize}`)

export const apiAdminGetSnapshotAgents = () =>
  apiV1Get<IResponse<SnapshotAgent[]>>('admin/snapshot-agents')
