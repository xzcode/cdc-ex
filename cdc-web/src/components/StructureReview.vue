<script setup lang="ts">
import {computed,ref,onMounted} from 'vue'
import Icon from './Icon.vue'
import type {Api,Task,StructurePlan} from '../types'
const props=defineProps<{ids:string[];tasks:Task[];api:Api;t:(key:string,values?:Record<string,string|number>)=>string}>()
const emit=defineEmits<{busy:[value:boolean];updated:[];cancel:[]}>()
type Row={id:string;plan:StructurePlan|null;selected:boolean;error:string;created:boolean}
const rows=ref<Row[]>(props.ids.map(id=>({id,plan:null,selected:false,error:'',created:false})))
const busy=ref(false),progress=ref(0),confirm=ref(false),focus=ref(props.ids[0]||'')
const eligible=computed(()=>rows.value.filter(row=>row.plan?.canCreate&&!row.error))
const selected=computed(()=>eligible.value.filter(row=>row.selected))
const activeRow=computed(()=>rows.value.find(row=>row.id===focus.value))
const taskName=(id:string)=>props.tasks.find(task=>task.id===id)?.name||id
const status=(row:Row)=>props.t(row.error?(row.plan?'structureFailed':'structureUnsupported'):row.created?'structureCreated':row.plan?({MISSING:'structureMissing',MATCHED:'structureMatched',DIFFERENT:'structureDifferent'} as const)[row.plan.status]:'structureUninspected')
const diffName=(kind:string)=>props.t(({MISSING_FIELD:'structureMissingField',EXTRA_FIELD:'structureExtraField',FIELD_CHANGED:'structureFieldChanged',KEY_CHANGED:'structureKeyChanged',COLUMN_ORDER:'structureOrder'} as Record<string,string>)[kind]||kind)
function warning(code:string){return props.t(({REPLICATION_SCHEMA_ONLY:'structureReplicationOnly',TEXT_COLLATION_NORMALIZED:'structureCollation',GENERATION_OR_CONNECTION_LOCKED:'structureLocked'} as Record<string,string>)[code]||code)}
async function run(action:()=>Promise<void>){if(busy.value)return;busy.value=true;emit('busy',true);progress.value=0;try{await action()}finally{busy.value=false;emit('busy',false)}}
async function inspect(){await run(async()=>{
 confirm.value=false
 for(const row of rows.value){
  row.selected=false;row.error='';row.created=false;row.plan=null
  try{row.plan=await props.api<StructurePlan>('/tasks/'+encodeURIComponent(row.id)+'/structure')}catch(e){row.error=(e as Error).message}
  progress.value++
 }
})}
async function create(){if(!confirm.value||!selected.value.length)return
 const batch=selected.value.slice()
 await run(async()=>{
  confirm.value=false
  for(const row of batch){
   try{
    row.plan=await props.api<StructurePlan>('/tasks/'+encodeURIComponent(row.id)+'/structure/create','POST',{revision:row.plan!.revision,confirm:true})
    row.selected=false;row.created=row.plan.status==='MATCHED'
   }catch(e){row.error=(e as Error).message;row.selected=false}
   progress.value++
  }
  emit('updated')
 })
}
function chooseAll(){const checked=selected.value.length===eligible.value.length;for(const row of eligible.value)row.selected=!checked;confirm.value=false}
onMounted(()=>void inspect())
</script>
<template>
 <div class="modal-body structure-review">
  <p class="modal-description">{{ t('structureIntro') }}</p><p class="field-hint">{{ t('structurePairs') }}</p>
  <div class="batch-discovery"><button class="button secondary small" :disabled="busy" @click="inspect"><Icon name="refresh" :size="15"/>{{ t('structureScan') }}</button><button class="button secondary small" :disabled="busy||!eligible.length" @click="chooseAll">{{ t('structureSelectAll') }}</button><span class="subtle-label">{{ busy?t('structureInspecting',{n:progress,total:rows.length}):t('selectedTasks',{n:selected.length}) }}</span></div>
  <div class="table-scroll structure-list"><table><thead><tr><th></th><th>{{ t('task') }}</th><th>{{ t('destination') }}</th><th>{{ t('state') }}</th></tr></thead><tbody><tr v-for="row in rows" :key="row.id" :class="{ 'structure-current':focus===row.id }"><td><input type="checkbox" v-model="row.selected" :disabled="busy||!row.plan?.canCreate||!!row.error" :aria-label="t('selectTask',{name:row.id})" @change="confirm=false"/></td><td><button class="text-button" @click="focus=row.id">{{ taskName(row.id) }}<Icon name="chevron" :size="14"/></button><small class="table-caption mono">{{ row.id }}</small></td><td class="mono">{{ row.plan?row.plan.namespace+'.'+row.plan.table:'—' }}</td><td><span class="badge" :class="row.error?'danger':row.plan?.status==='MATCHED'?'success':row.plan?'warning':'neutral'">{{ status(row) }}</span></td></tr></tbody></table></div>
  <section v-if="activeRow" class="structure-detail"><div class="section-divider"><span>{{ t('structureReview') }} · {{ taskName(activeRow.id) }}</span></div>
   <div v-if="activeRow.error" class="notice danger" role="alert"><Icon name="warning"/><span>{{ activeRow.error }}</span></div>
   <template v-if="activeRow.plan">
    <p v-for="w in activeRow.plan.warnings" :key="w" class="field-hint">{{ warning(w) }}</p>
    <pre class="ddl-preview structure-sql">{{ activeRow.plan.sql }}</pre>
    <div v-if="activeRow.plan.differences.length" class="table-scroll structure-differences"><table><thead><tr><th>{{ t('structureField') }}</th><th>{{ t('structureDifference') }}</th><th>{{ t('structureExpected') }}</th><th>{{ t('structureActual') }}</th></tr></thead><tbody><tr v-for="(diff,i) in activeRow.plan.differences" :key="i"><td class="mono">{{ diff.field||'—' }}</td><td>{{ diffName(diff.kind) }}</td><td class="mono">{{ diff.expected||'—' }}</td><td class="mono">{{ diff.actual||'—' }}</td></tr></tbody></table></div>
    <p v-if="activeRow.created" class="field-hint">{{ t('structureCreatedHint') }}</p>
   </template>
  </section>
  <p class="field-hint">{{ t('structureRefreshHint') }}</p>
  <label class="check-field"><input v-model="confirm" type="checkbox" :disabled="busy||!selected.length"/><span>{{ t('structureConfirm') }}</span></label>
 </div>
 <footer class="modal-footer"><button class="button secondary" :disabled="busy" @click="emit('cancel')">{{ t('close') }}</button><button class="button primary" :disabled="busy||!confirm||!selected.length" @click="create">{{ t('structureApply') }}</button></footer>
</template>
