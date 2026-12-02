<script setup lang="ts">
import { computed,reactive,ref } from 'vue'
import Icon from './Icon.vue'
import type { Api,Connection,ConnectorCaps,Task,Mapping } from '../types'
const props=defineProps<{task:Task;copy:boolean;connections:Connection[];connectors:Record<string,ConnectorCaps>;api:Api;t:(key:string,values?:Record<string,string|number>)=>string;modeLabel:(mode:string,type?:string)=>string;connectorName:(type:string)=>string}>()
const emit=defineEmits<{complete:[task:Task];busy:[value:boolean];cancel:[]}>()
const original=props.task
const canConfigure=props.copy||original.definitionEditable===true
const draft=reactive({id:props.copy?original.id.slice(0,59)+'-copy':original.id,name:props.copy?(original.name+' ('+props.t('copySuffix')+')').slice(0,128):original.name,group:original.group||'',source:original.sourceConnectionId,sink:props.copy?'':original.sinkConnectionId,mode:original.snapshotMode,
  journalBytes:original.limits?.journalBytes??268435456,journalEvents:original.limits?.journalEvents??1000000,batchSize:original.limits?.batchSize??128,maxFailures:original.limits?.maxFailures??12})
const src=computed(()=>props.connections.find(c=>c.id===draft.source)),dst=computed(()=>props.connections.find(c=>c.id===draft.sink))
const resourceKey=(c?:Connection)=>c?.type==='KAFKA'?'topic':'table'
const resource=(c?:Connection)=>c?.options[resourceKey(c)]||''
const sourceClient=computed(()=>({MYSQL:'replicationServerId',MARIADB:'replicationServerId',POSTGRESQL:'slot',KAFKA:'groupId'} as Record<string,string>)[src.value?.type||'']||'')
const sourceCustom=ref(props.copy||Object.keys(original.sourceOverrides||{}).length>0)
const targetCustom=ref(!props.copy&&Object.keys(original.sinkOverrides||{}).length>0)
const sourceName=ref(original.sourceResource||resource(src.value)),targetName=ref(props.copy?'':original.sinkResource||resource(dst.value))
const client=ref(props.copy?'':(original.sourceOverrides||{})[sourceClient.value]||src.value?.options[sourceClient.value]||'')
const publication=ref(props.copy?'':original.sourceOverrides?.publication||src.value?.options.publication||'')
const modes=computed(()=>{const c=src.value;const all=(props.connectors[c?.type||'']?.sourceModes||['initial','no_data']).filter(x=>x!=='resume');return c?.type==='CLICKHOUSE'&&all.includes(c.options.mode||'')?[c.options.mode!]:all})
function normalizeMode(){if(!modes.value.includes(draft.mode))draft.mode=modes.value.includes(src.value?.options.startOffset||'')?src.value!.options.startOffset!:modes.value.includes('initial')?'initial':modes.value[0]||'initial'}
normalizeMode()
function changeSource(){sourceCustom.value=props.copy;sourceName.value=resource(src.value);client.value=props.copy?'':src.value?.options[sourceClient.value]||'';publication.value=props.copy?'':src.value?.options.publication||'';normalizeMode()}
function changeTarget(){targetCustom.value=props.copy&&draft.sink===original.sinkConnectionId;targetName.value=targetCustom.value?'':resource(dst.value)}
const mappingText=ref(JSON.stringify(original.mapping,null,2)),busy=ref(false),error=ref('')
function parseMapping():Mapping{
  let m:unknown;try{m=JSON.parse(mappingText.value)}catch{throw new Error(props.t('mappingJsonInvalid'))}
  if(!m||typeof m!=='object'||Array.isArray(m))throw new Error(props.t('mappingJsonInvalid'))
  const value=m as Mapping
  const map=(v:unknown)=>!!v&&typeof v==='object'&&!Array.isArray(v)&&Object.values(v).every(x=>typeof x==='string')
  if(!map(value.rename)||!map(value.conversions)||!Array.isArray(value.exclude)||!value.exclude.every(x=>typeof x==='string')||Object.keys(value).some(k=>!['rename','conversions','exclude'].includes(k)))throw new Error(props.t('mappingJsonInvalid'))
  return value
}
async function save(){
 if(busy.value)return
 busy.value=true;emit('busy',true);error.value=''
 try{
  if(!draft.name.trim()||!original.definitionRevision)throw new Error(props.t('requiredName'))
  const path='/tasks/'+encodeURIComponent(original.id),revision=original.definitionRevision
  if(!canConfigure){emit('complete',await props.api<Task>(path+'/metadata','PUT',{name:draft.name.trim(),group:draft.group,revision}));return}
  if(!/^[A-Za-z0-9_-]{1,64}$/.test(draft.id)||!src.value||!dst.value)throw new Error(props.t('requiredName'))
  if(![draft.journalBytes,draft.journalEvents,draft.batchSize,draft.maxFailures].every(n=>Number.isSafeInteger(n)&&n>0))throw new Error(props.t('batchRowInvalid'))
  const sourceOverrides:Record<string,string>={},sinkOverrides:Record<string,string>={}
  if(sourceCustom.value){
   if(!sourceName.value.trim()||(sourceClient.value&&!client.value.trim())||(sourceClient.value==='slot'&&!publication.value.trim()))throw new Error(props.t('batchRowInvalid'))
   sourceOverrides[resourceKey(src.value)]=sourceName.value.trim()
   if(sourceClient.value)sourceOverrides[sourceClient.value]=client.value.trim()
   if(sourceClient.value==='slot')sourceOverrides.publication=publication.value.trim()
  }
  if(targetCustom.value){if(!targetName.value.trim())throw new Error(props.t('batchRowInvalid'));sinkOverrides[resourceKey(dst.value)]=targetName.value.trim()}
  const definition={id:draft.id,name:draft.name.trim(),group:draft.group,sourceConnectionId:draft.source,sinkConnectionId:draft.sink,snapshotMode:draft.mode,mapping:parseMapping(),sourceOverrides,sinkOverrides,journalBytes:draft.journalBytes,journalEvents:draft.journalEvents,batchSize:draft.batchSize,maxFailures:draft.maxFailures}
  emit('complete',await props.api<Task>(path+(props.copy?'/copy':'/definition'),props.copy?'POST':'PUT',{definition,revision}))
 }catch(e){error.value=(e as Error).message}finally{busy.value=false;emit('busy',false)}
}
</script>
<template>
<form @submit.prevent="save">
 <div class="modal-body editor-body">
  <p class="modal-description">{{ t(copy?'copyTaskHint':canConfigure?'editTaskHint':'metadataOnly') }}</p>
  <div v-if="error" class="notice danger" role="alert"><Icon name="warning"/><span>{{ error }}</span></div>
  <fieldset :disabled="busy" class="batch-fieldset">
   <div class="form-grid">
    <label class="field"><span>{{ t('name') }}</span><input v-model="draft.name" required maxlength="128"/></label>
    <label class="field"><span>{{ t('id') }}</span><input v-model="draft.id" required maxlength="64" :disabled="!copy" spellcheck="false"/></label>
    <label class="field span-2"><span>{{ t('taskGroup') }}</span><input v-model="draft.group" maxlength="80"/></label>
   </div>
   <template v-if="canConfigure">
    <div class="section-divider"><span>{{ t('chooseEndpoints') }}</span></div>
    <div class="form-grid">
     <label class="field"><span>{{ t('source') }}</span><select v-model="draft.source" :aria-label="t('source')" @change="changeSource" required><option value="">{{ t('selectConnection') }}</option><option v-for="c in connections" :key="c.id" :value="c.id">{{ c.name }} · {{ connectorName(c.type) }}</option></select></label>
     <label class="field"><span>{{ t('destination') }}</span><select v-model="draft.sink" :aria-label="t('destination')" @change="changeTarget" required><option value="">{{ t('selectConnection') }}</option><option v-for="c in connections" :key="c.id" :value="c.id">{{ c.name }} · {{ connectorName(c.type) }}</option></select></label>
     <div class="editor-endpoint"><label class="check-field"><input v-model="sourceCustom" type="checkbox" :disabled="copy"/>{{ t('sourceSelector') }}</label><template v-if="sourceCustom"><label class="field"><span>{{ t('sourceResource') }}</span><input v-model="sourceName" required spellcheck="false"/></label><label v-if="sourceClient" class="field"><span>{{ t(sourceClient) }}</span><input v-model="client" required spellcheck="false"/></label><label v-if="sourceClient==='slot'" class="field"><span>{{ t('publication') }}</span><input v-model="publication" required spellcheck="false"/></label><p v-if="copy&&sourceClient" class="field-hint">{{ t('newReplicationIdentity') }}</p></template><p v-else class="field-hint">{{ resource(src) }}</p></div>
     <div class="editor-endpoint"><label class="check-field"><input v-model="targetCustom" type="checkbox"/>{{ t('targetSelector') }}</label><label v-if="targetCustom" class="field"><span>{{ t('targetResource') }}</span><input v-model="targetName" required spellcheck="false"/></label><p v-else class="field-hint">{{ resource(dst) }}</p><p v-if="copy" class="field-hint">{{ t('copyNewDestination') }}</p></div>
     <label class="field span-2"><span>{{ t('snapshotMode') }}</span><select v-model="draft.mode" :aria-label="t('snapshotMode')"><option v-for="mode in modes" :key="mode" :value="mode">{{ modeLabel(mode,src?.type) }}</option></select></label>
    </div>
    <div class="section-divider"><span>{{ t('mapFields') }}</span></div>
    <label class="field"><span>{{ t('mappingJson') }}</span><textarea v-model="mappingText" rows="7" spellcheck="false" class="mono"/></label>
    <details class="advanced-options"><summary>{{ t('resourceLimits') }}</summary><div class="form-grid resource-grid">
      <label class="field"><span>{{ t('journalBytes') }}</span><input v-model.number="draft.journalBytes" type="number" min="1024" max="1099511627776" step="1"/></label>
      <label class="field"><span>{{ t('journalEvents') }}</span><input v-model.number="draft.journalEvents" type="number" min="1" max="1000000000" step="1"/></label>
      <label class="field"><span>{{ t('batchSize') }}</span><input v-model.number="draft.batchSize" type="number" min="1" max="10000" step="1"/></label>
      <label class="field"><span>{{ t('maxFailures') }}</span><input v-model.number="draft.maxFailures" type="number" min="1" max="1000" step="1"/></label>
    </div></details>
   </template>
   <div v-else class="notice information editor-lock"><Icon name="lock"/>{{ t('editConfigLocked') }}</div>
  </fieldset>
 </div>
 <footer class="modal-footer"><button class="button secondary" type="button" :disabled="busy" @click="emit('cancel')">{{ t('cancel') }}</button><button class="button primary" type="submit" :disabled="busy"><span v-if="busy" class="spinner"/>{{ t(copy?'copyTask':'saveTask') }}</button></footer>
</form>
</template>
