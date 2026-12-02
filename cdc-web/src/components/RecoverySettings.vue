<script setup lang="ts">
import { onMounted,ref,reactive,watch } from 'vue'
import Icon from './Icon.vue'
import type {Api,RecoveryStatus,Task} from '../types'
const props=defineProps<{task:Task;api:Api;t:(key:string,values?:Record<string,string|number>)=>string;date:(value?:number|string)=>string}>()
const emit=defineEmits<{updated:[]}>()
const saved=ref<RecoveryStatus|null>(null),busy=ref(false),error=ref(''),notice=ref('')
const draft=reactive({enabled:false,maxAttempts:3,initialDelaySeconds:10})
const endpoint='/tasks/'+encodeURIComponent(props.task.id)+'/recovery'
function apply(value:RecoveryStatus,overwrite:boolean){saved.value=value;if(overwrite)Object.assign(draft,value.policy)}
async function load(overwrite=false){
 if(busy.value)return
 try{apply(await props.api<RecoveryStatus>(endpoint),overwrite)}catch(e){error.value=(e as Error).message}
}
async function save(cancel=false){
 if(busy.value)return;busy.value=true;error.value='';notice.value=''
 try{
   apply(await props.api<RecoveryStatus>(endpoint+(cancel?'/cancel':''),cancel?'POST':'PUT',cancel?undefined:{...draft}),!cancel)
   if(!cancel)notice.value=props.t('recoverySaved')
   emit('updated')
 }catch(e){error.value=(e as Error).message}finally{busy.value=false}
}
onMounted(()=>void load(true))
watch(()=>props.task.nextRetryAt,()=>void load(false))
</script>
<template>
<details class="advanced-options recovery-settings">
 <summary>{{ t('recoverySettings') }} <span v-if="task.nextRetryAt" class="badge warning">{{ t('recoveryWaiting') }}</span></summary>
 <p class="field-hint">{{ t('recoveryHint') }}</p>
 <div v-if="error" class="notice danger" role="alert"><Icon name="warning"/><span>{{ error }}</span></div>
 <form v-if="saved" @submit.prevent="save()">
  <fieldset :disabled="busy" class="batch-fieldset">
   <label class="check-field"><input type="checkbox" v-model="draft.enabled"/>{{ t('recoveryEnabled') }}</label>
   <div class="form-grid recovery-grid">
    <label class="field"><span>{{ t('recoveryAttempts') }}</span><input type="number" v-model.number="draft.maxAttempts" min="1" max="10" step="1" required/></label>
    <label class="field"><span>{{ t('recoveryInitialDelay') }}</span><input type="number" v-model.number="draft.initialDelaySeconds" min="5" max="300" step="1" required/></label>
   </div>
   <p class="field-hint">{{ t('recoveryRetryBudget') }}</p>
   <dl class="detail-list"><div><dt>{{ t('recoveryUsed') }}</dt><dd>{{ saved.attemptsUsed }}</dd></div><div><dt>{{ t('recoveryNext') }}</dt><dd>{{ saved.nextRetryAt?date(saved.nextRetryAt):t('recoveryNone') }}</dd></div></dl>
   <div class="detail-tools"><button type="submit" class="button primary small">{{ t('recoverySave') }}</button><button type="button" class="button secondary small" v-if="saved.nextRetryAt" @click="save(true)">{{ t('recoveryCancel') }}</button><button type="button" class="button secondary small" @click="load(true)"><Icon name="refresh" :size="15"/>{{ t('refresh') }}</button></div>
   <p v-if="notice" role="status" class="field-hint">{{ notice }}</p>
  </fieldset>
 </form>
 <button v-else type="button" class="button secondary small" @click="load(true)">{{ t('refresh') }}</button>
</details>
</template>
