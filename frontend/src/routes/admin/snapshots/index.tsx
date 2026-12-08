import { useQuery } from '@tanstack/react-query'
import { Link, createFileRoute } from '@tanstack/react-router'
import { format } from 'date-fns'
import { CheckCircle2Icon, CircleAlertIcon, ServerIcon } from 'lucide-react'
import { useTranslation } from 'react-i18next'

import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'

import PageTitle from '@/components/layout/page-title'

import { apiAdminGetSnapshotDaemons, apiAdminGetSnapshots } from '@/services/api/snapshot'

export const Route = createFileRoute('/admin/snapshots/')({
  component: SnapshotOperationsPage,
})

function SnapshotOperationsPage() {
  const { t } = useTranslation()
  const snapshotsQuery = useQuery({
    queryKey: ['admin', 'snapshots'],
    queryFn: () => apiAdminGetSnapshots().then((response) => response.data),
    refetchInterval: 15_000,
  })
  const daemonsQuery = useQuery({
    queryKey: ['admin', 'snapshot-daemons'],
    queryFn: () => apiAdminGetSnapshotDaemons().then((response) => response.data),
    refetchInterval: 15_000,
  })

  const snapshots = snapshotsQuery.data?.items ?? []
  const daemons = daemonsQuery.data ?? []

  return (
    <div className="space-y-4">
      <PageTitle title={t('snapshotAdmin.title')} description={t('snapshotAdmin.description')} />

      <div className="grid gap-4 md:grid-cols-2">
        <Card>
          <CardHeader className="flex flex-row items-center justify-between space-y-0">
            <CardTitle className="text-base">{t('snapshotAdmin.daemons')}</CardTitle>
            <ServerIcon className="text-muted-foreground size-5" />
          </CardHeader>
          <CardContent>
            <div className="text-3xl font-semibold">{daemons.length}</div>
            <p className="text-muted-foreground mt-1 text-sm">
              {t('snapshotAdmin.daemonsOnline', {
                online: daemons.filter((daemon) => daemon.online).length,
              })}
            </p>
          </CardContent>
        </Card>
        <Card>
          <CardHeader className="flex flex-row items-center justify-between space-y-0">
            <CardTitle className="text-base">{t('snapshotAdmin.operations')}</CardTitle>
            <CircleAlertIcon className="text-muted-foreground size-5" />
          </CardHeader>
          <CardContent>
            <div className="text-3xl font-semibold">{snapshotsQuery.data?.total ?? 0}</div>
            <p className="text-muted-foreground mt-1 text-sm">
              {t('snapshotAdmin.operationsHint')}
            </p>
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>{t('snapshotAdmin.daemonStatus')}</CardTitle>
        </CardHeader>
        <CardContent>
          <div className="overflow-hidden rounded-md border">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>{t('snapshotAdmin.node')}</TableHead>
                  <TableHead>{t('snapshotAdmin.version')}</TableHead>
                  <TableHead>{t('snapshotAdmin.mode')}</TableHead>
                  <TableHead>{t('snapshotAdmin.lastHeartbeat')}</TableHead>
                  <TableHead>{t('snapshotAdmin.status')}</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {daemons.map((daemon) => (
                  <TableRow key={daemon.nodeName}>
                    <TableCell className="font-medium">{daemon.nodeName}</TableCell>
                    <TableCell>{daemon.daemonVersion}</TableCell>
                    <TableCell>{daemon.mode}</TableCell>
                    <TableCell>
                      {format(new Date(daemon.lastHeartbeatAt), 'yyyy-MM-dd HH:mm:ss')}
                    </TableCell>
                    <TableCell>
                      <Badge variant={daemon.online ? 'default' : 'secondary'}>
                        {daemon.online ? <CheckCircle2Icon /> : <CircleAlertIcon />}
                        {daemon.online ? t('snapshotAdmin.online') : t('snapshotAdmin.offline')}
                      </Badge>
                    </TableCell>
                  </TableRow>
                ))}
                {!daemonsQuery.isLoading && daemons.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={5} className="text-muted-foreground h-20 text-center">
                      {t('snapshotAdmin.noDaemons')}
                    </TableCell>
                  </TableRow>
                )}
              </TableBody>
            </Table>
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>{t('snapshotAdmin.recentOperations')}</CardTitle>
        </CardHeader>
        <CardContent>
          <div className="overflow-hidden rounded-md border">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>{t('snapshotAdmin.job')}</TableHead>
                  <TableHead>{t('snapshotAdmin.user')}</TableHead>
                  <TableHead>{t('snapshotAdmin.node')}</TableHead>
                  <TableHead>{t('snapshotAdmin.image')}</TableHead>
                  <TableHead>{t('snapshotAdmin.status')}</TableHead>
                  <TableHead>{t('snapshotAdmin.createdAt')}</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {snapshots.map((snapshot) => (
                  <TableRow key={snapshot.operationID}>
                    <TableCell>{snapshot.sourceJobName ?? '—'}</TableCell>
                    <TableCell>{snapshot.username ?? snapshot.userID}</TableCell>
                    <TableCell>{snapshot.sourceNodeName ?? '—'}</TableCell>
                    <TableCell>
                      {snapshot.status === 'Finished' && snapshot.imageLink ? (
                        <div className="flex flex-wrap items-center gap-2">
                          <code className="bg-muted rounded px-1.5 py-0.5 font-mono text-xs">
                            {snapshot.imageLink}
                          </code>
                          <Link to="/admin/env/images" className="text-primary hover:underline">
                            {t('snapshotAdmin.viewImage')}
                          </Link>
                        </div>
                      ) : (
                        '—'
                      )}
                    </TableCell>
                    <TableCell>
                      <Badge variant="outline">{snapshot.status}</Badge>
                    </TableCell>
                    <TableCell>
                      {format(new Date(snapshot.createdAt), 'yyyy-MM-dd HH:mm:ss')}
                    </TableCell>
                  </TableRow>
                ))}
                {!snapshotsQuery.isLoading && snapshots.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={6} className="text-muted-foreground h-20 text-center">
                      {t('snapshotAdmin.noOperations')}
                    </TableCell>
                  </TableRow>
                )}
              </TableBody>
            </Table>
          </div>
        </CardContent>
      </Card>
    </div>
  )
}
