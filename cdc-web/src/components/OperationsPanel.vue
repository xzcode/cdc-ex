<script setup lang="ts">
import {computed,onMounted,onBeforeUnmount,ref,watch} from 'vue'
import Icon from './Icon.vue'
import type {Api,Task,MonitorHistory,OperationalAlerts,MonitorPoint,NotificationStatus} from '../types'
const props=defineProps<{tasks:Task[];api:Api;t:(key:string,values?:Record<string,string|number>)=>string;rate:(value?:number|null)=>string;duration:(value?:number|null)=>string;date:(value?:string|number)=>string}>()
const emit=defineEmits<{openTask:[id:string]}>()
const taskId=ref(''),minutes=ref(1440),openOnly=ref(true),history=ref<MonitorHistory|null>(null),alerts=ref<OperationalAlerts|null>(null),error=ref(''),loading=ref(false),acking=ref<number|null>(null)
const notifications=ref<NotificationStatus|null>(null)
const ranges=[{value:60,key:'rangeHour'},{value:360,key:'range6Hours'},{value:1440,key:'rangeDay'},{value:10080,key:'rangeWeek'},{value:43200,key:'rangeMonth'}]
let timer:ReturnType<typeof setInterval>|undefined,sequence=0
async function load(){
 const request=++sequence;loading.value=true;error.value=''
 try{
  const [h,a,n]=await Promise.all([props.api<MonitorHistory>('/operations/history?minutes='+minutes.value+'&taskId='+encodeURIComponent(taskId.value)),props.api<OperationalAlerts>('/operations/alerts?openOnly='+openOnly.value),props.api<NotificationStatus>('/operations/notifications')])
  if(request===sequence){history.value=h;alerts.value=a;notifications.value=n}
 }catch(e){if(request===sequence)error.value=(e as Error).message}finally{if(request===sequence)loading.value=false}
}
async function acknowledge(id:number){
 if(acking.value!=null)return;acking.value=id;error.value=''
 try{await props.api('/operations/alerts/'+id+'/ack','POST');await load()}catch(e){error.value=(e as Error).message}finally{acking.value=null}
}
onMounted(()=>{void load();timer=setInterval(()=>{if(!document.hidden&&!loading.value&&acking.value==null)void load()},10000)})
onBeforeUnmount(()=>{sequence++;if(timer)clearInterval(timer)})
watch([taskId,minutes,openOnly],()=>void load())
const latest=computed(()=>history.value?.points.at(-1))
const maxRate=computed(()=>Math.max(1,...(history.value?.points||[]).flatMap(p=>p.complete?[p.capturedPerSecond||0,p.deliveredPerSecond||0]:[])))
function coordinate(p:MonitorPoint,key:'capturedPerSecond'|'deliveredPerSecond'){
 const h=history.value!;const x=52+Math.max(0,Math.min(1,(p.at-h.from)/(h.to-h.from)))*650
 return x.toFixed(1)+' '+(142-(p[key]||0)/maxRate.value*120).toFixed(1)
}
function chartPath(key:'capturedPerSecond'|'deliveredPerSecond'){
 const h=history.value;if(!h)return ''
 let last:MonitorPoint|null=null;const pieces:string[]=[]
 for(const p of h.points){
  if(!p.complete||p[key]==null){last=null;continue}
  pieces.push((last&&p.at-last.at<=h.bucketMillis*1.5?'L':'M')+coordinate(p,key));last=p
 }return pieces.join(' ')
}
const status=computed(()=>props.t(({OK:'collectionOk',STARTING:'collectionStarting',UNAVAILABLE:'collectionUnavailable',CAPACITY_REACHED:'collectionCapacity',DISK_GUARD:'collectionDiskGuard'} as Record<string,string>)[history.value?.collectionStatus||'STARTING']||'collectionUnavailable'))
const deliveryStatus=(status:string)=>props.t(({SENT:'notificationSent',PENDING:'notificationPending',SENDING:'notificationSending',FAILED:'notificationFailed',CANCELLED:'notificationCancelled',DISABLED:'notificationDisabled',OK:'notificationReady',IDLE:'collectionStarting',UNAVAILABLE:'collectionUnavailable'} as Record<string,string>)[status]||status)
const channelName=(channel:string)=>props.t(channel==='EMAIL'?'notificationEmail':'notificationWebhook')
const taskName=(id:string)=>props.tasks.find(t=>t.id===id)?.name||id
</script>
<template>
<div class="operations-layout">
 <div v-if="error" class="notice danger" role="alert"><Icon name="warning"/><span>{{ error }}</span></div>
 <section class="panel operations-history">
  <div class="panel-header"><h2><Icon name="activity" :size="19"/>{{ t('historyTitle') }}</h2><button class="icon-button" :aria-label="t('refresh')" :disabled="loading" @click="load"><Icon name="refresh" :size="17"/></button></div>
  <div class="operations-toolbar"><label class="field"><span>{{ t('scopeTask') }}</span><select v-model="taskId" :aria-label="t('scopeTask')"><option value="">{{ t('allTasksScope') }}</option><option v-for="task in tasks" :key="task.id" :value="task.id">{{ task.name }} · {{ task.id }}</option></select></label><label class="field"><span>{{ t('historyRange') }}</span><select v-model.number="minutes" :aria-label="t('historyRange')"><option v-for="r in ranges" :key="r.value" :value="r.value">{{ t(r.key) }}</option></select></label><div class="ops-status"><span class="badge" :class="history?.collectionStatus==='OK'?'success':'warning'">{{ status }}</span><small v-if="history">{{ t('historyRetention',{days:history.retentionDays,seconds:history.intervalSeconds}) }}</small></div></div>
  <div v-if="latest" class="monitor-values"><div><span>{{ t('captureRate') }}</span><strong>{{ rate(latest.complete?latest.capturedPerSecond:null) }}</strong></div><div><span>{{ t('deliveryRate') }}</span><strong>{{ rate(latest.complete?latest.deliveredPerSecond:null) }}</strong></div><div><span>{{ t('activePending') }}</span><strong>{{ latest.pending==null?'—':latest.pending }}</strong><small>{{ date(latest.at) }}</small></div></div>
  <div v-if="history?.points.length" class="operations-chart"><svg viewBox="0 0 720 177" role="img" :aria-label="t('historyTitle')"><g v-for="n in [0,1,2,3]" :key="n"><line x1="52" x2="702" :y1="22+n*40" :y2="22+n*40" stroke="#dce5eb" stroke-dasharray="4 4"/><text x="45" :y="26+n*40" text-anchor="end" fill="currentColor" font-size="10">{{ rate(maxRate*(1-n/3)) }}</text></g><path :d="chartPath('capturedPerSecond')" stroke="#3576a9" stroke-width="2.2" fill="none"/><path :d="chartPath('deliveredPerSecond')" stroke="#07865d" stroke-width="2.2" fill="none"/><text x="52" y="163" font-size="10" fill="currentColor">{{ date(history.from) }}</text><text x="702" y="163" text-anchor="end" font-size="10" fill="currentColor">{{ date(history.to) }}</text></svg><div class="monitor-legend"><span><i/>{{ t('captureRate') }}</span><span><i class="delivery-line"/>{{ t('deliveryRate') }}</span></div></div>
  <div v-else class="quiet-empty"><Icon name="activity" :size="25"/><p>{{ t('historyEmpty') }}</p></div>
  <p class="monitor-note">{{ t('historyCoverage') }} {{ t('delayHint') }}</p>
  <div v-if="history?.points.length" class="table-scroll ops-samples"><table><thead><tr><th>{{ t('timestamp') }}</th><th>{{ t('captureRate') }}</th><th>{{ t('deliveryRate') }}</th><th>{{ t('activePending') }}</th><th>{{ t('deliveryDelay') }}</th><th>{{ t('samples') }}</th></tr></thead><tbody><tr v-for="p in history.points.slice(-6).reverse()" :key="p.at"><td>{{ date(p.at) }}</td><td>{{ rate(p.complete?p.capturedPerSecond:null) }}</td><td>{{ rate(p.complete?p.deliveredPerSecond:null) }}</td><td>{{ p.pending??'—' }}</td><td>{{ duration(p.lastDeliveryDelayMillis) }}</td><td>{{ p.sampleCount }} <small v-if="!p.complete" class="muted">{{ t('historyPartial') }}</small></td></tr></tbody></table></div>
 </section>
 <section class="panel"><div class="panel-header"><h2><Icon name="warning" :size="18"/>{{ t('alertsTitle') }} <span class="count-pill">{{ alerts?.total??0 }}</span></h2><label class="check-field"><input v-model="openOnly" type="checkbox"/>{{ t('openAlertsOnly') }}</label></div>
 <p class="panel-description">{{ t('alertsHint') }}</p>
 <div v-if="!alerts?.items.length" class="quiet-empty"><Icon name="shield" :size="27"/><p>{{ t('alertsEmpty') }}</p></div>
 <div v-else class="table-scroll operations-alerts"><table><thead><tr><th>{{ t('task') }}</th><th>{{ t('alertCode') }}</th><th>{{ t('alertFirstSeen') }}</th><th>{{ t('alertLastSeen') }}</th><th>{{ t('state') }}</th><th>{{ t('actions') }}</th></tr></thead><tbody><tr v-for="a in alerts.items" :key="a.id"><td><button v-if="tasks.some(task=>task.id===a.taskId)" class="text-button" @click="emit('openTask',a.taskId)">{{ taskName(a.taskId) }}</button><span v-else>{{ a.taskId }}</span></td><td><strong>{{ t(a.condition==='TASK_BLOCKED'?'alertBlocked':'alertRetrying') }}</strong><small class="table-caption mono">{{ a.code }}</small></td><td>{{ date(a.openedAt) }}</td><td>{{ date(a.lastSeenAt) }}</td><td><span class="badge" :class="a.closedAt?'neutral':a.condition==='TASK_BLOCKED'?'danger':'warning'">{{ t(a.closedAt?'alertClosed':'alertOpen') }}</span><small v-if="a.acknowledgedAt" class="table-caption">{{ t('alertAcknowledged') }} · {{ date(a.acknowledgedAt) }}</small></td><td><button v-if="!a.acknowledgedAt" class="button secondary small" :disabled="acking!=null" @click="acknowledge(a.id)">{{ t('ackAlert') }}</button><span v-else class="muted">—</span></td></tr></tbody></table></div>
 <p v-if="alerts&&alerts.total>alerts.items.length" class="monitor-note">{{ t('alertTruncated',{shown:alerts.items.length,total:alerts.total}) }}</p>
 </section>
 <section class="panel notification-panel">
  <div class="panel-header"><h2><Icon name="bell" :size="19"/>{{ t('notificationTitle') }}</h2><span v-if="notifications" class="badge" :class="notifications.workerStatus==='OK'?'success':notifications.workerStatus==='UNAVAILABLE'?'warning':'neutral'">{{ deliveryStatus(notifications.workerStatus) }}</span></div>
  <p class="panel-description">{{ t('notificationHint') }}</p>
  <div class="notification-summary" v-if="notifications">
   <div><small>{{ t('notificationChannels') }}</small><strong>{{ notifications.channels.map(channelName).join(' · ')||t('notificationDisabled') }}</strong></div>
   <div><small>{{ t('notificationPending') }}</small><strong>{{ (notifications.counts.PENDING||0)+(notifications.counts.SENDING||0) }}</strong></div>
   <div><small>{{ t('notificationSent') }}</small><strong>{{ notifications.counts.SENT||0 }}</strong></div>
   <div><small>{{ t('notificationFailed') }}</small><strong>{{ notifications.counts.FAILED||0 }}</strong></div>
  </div>
  <div v-if="notifications?.recent.length" class="table-scroll notification-table"><table><thead><tr><th>{{ t('task') }}</th><th>{{ t('notificationChannels') }}</th><th>{{ t('alertCode') }}</th><th>{{ t('state') }}</th><th>{{ t('notificationAttempts') }}</th><th>{{ t('timestamp') }}</th></tr></thead><tbody><tr v-for="n in notifications.recent" :key="n.id"><td>{{ taskName(n.taskId) }}</td><td>{{ channelName(n.channel) }}</td><td class="mono">{{ n.code }}</td><td><span class="badge" :class="n.status==='SENT'?'success':n.status==='FAILED'?'danger':n.status==='PENDING'||n.status==='SENDING'?'warning':'neutral'">{{ deliveryStatus(n.status) }}</span><small v-if="n.error" class="table-caption mono">{{ n.error }}</small></td><td>{{ n.attempts }}</td><td>{{ date(n.updatedAt) }}</td></tr></tbody></table></div>
  <div v-else class="quiet-empty"><Icon name="bell" :size="24"/><p>{{ t('notificationEmpty') }}</p></div>
 </section>
</div>
</template>
