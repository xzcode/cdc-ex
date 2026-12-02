#!/usr/bin/env node
// Real browser acceptance against an isolated EX CDC server and MySQL fixture.
// Invoked by security-smoke.sh with CDC_TEST_UI=true; no API mocking.
import { createRequire } from 'node:module'
import { existsSync, mkdirSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
const require = createRequire(new URL('../cdc-web/package.json', import.meta.url))
const { chromium, expect } = require('@playwright/test')

function required(name) { const value = process.env[name]; if (!value) throw new Error(`Missing ${name}`); return value }
const base = required('CDC_UI_BASE_URL').replace(/\/$/, '')
const token = required('CDC_UI_TOKEN')
const port = required('CDC_UI_DB_PORT')
const user = required('CDC_UI_DB_USER')
const password = required('CDC_UI_DB_PASSWORD')
const sourceDatabase = process.env.CDC_UI_SOURCE_DATABASE || 'ui_src'
const targetDatabase = process.env.CDC_UI_TARGET_DATABASE || 'ui_dst'
const secondTargetDatabase = process.env.CDC_UI_SECOND_TARGET_DATABASE
const prefix = `ui-${Date.now()}`
const sourceId = `${prefix}-source`, sinkId = `${prefix}-sink`, taskId = `${prefix}-task`
const secondSourceId = `${prefix}-source2`, secondSinkId = `${prefix}-sink2`, secondTaskId = `${prefix}-task2`
const replicationId = Number(process.env.CDC_UI_REPLICATION_ID || '47654')
const screenshots = process.env.CDC_UI_ARTIFACT_DIR || process.env.CDC_UI_SCREENSHOT_DIR || join(process.cwd(), 'ui-artifacts')
mkdirSync(screenshots, { recursive: true })
const executablePath = process.env.CDC_UI_CHROMIUM || (existsSync('/usr/lib/chromium/chromium') ? '/usr/lib/chromium/chromium' : undefined)
const browser = await chromium.launch({ executablePath, headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage'] })
const context = await browser.newContext({ viewport: { width: 1440, height: 1000 }, locale: 'en-US' })
const page = await context.newPage()
const errors = []
page.on('pageerror', error => errors.push(error.message))
page.on('console', message => { if (message.type() === 'error' && !message.text().includes('favicon')) errors.push(message.text()) })
page.on('request', request => {
  if (request.url().includes('/api/')) {
    if (request.url().includes(token) || request.url().includes(password)) errors.push('Credential appeared in request URL')
    if (request.headers().authorization !== `Bearer ${token}`) errors.push('Authenticated UI request omitted authorization header')
  }
})
async function api(path) {
  const response = await fetch(`${base}/api${path}`, { headers: { Authorization: `Bearer ${token}` } })
  if (!response.ok) throw new Error(`UI fixture API returned HTTP ${response.status}`)
  return response.json()
}
async function task(id = taskId) { return (await api('/tasks')).find(item => item.id === id) }
function taskRow(id) { return page.locator('.task-table tbody tr').filter({ has: page.getByText(id, { exact: true }) }) }
async function refresh() {
  if (await page.getByRole('dialog').isVisible()) {
    await page.waitForResponse(response => response.url().endsWith('/api/tasks') && response.request().method() === 'GET', { timeout: 20000 })
  } else await page.getByRole('button', { name: 'Refresh', exact: true }).click()
}
async function waitState(accepted, id = taskId) {
  await expect.poll(async () => (await task(id))?.state, { timeout: 90000, intervals: [500, 1000, 2000] }).toMatch(new RegExp(`^(${accepted.join('|')})$`))
  await refresh()
}
async function waitDelivered(id = taskId) {
  await expect.poll(async () => {
    const data = await task(id); const journal = data?.health?.journal
    return !!journal && journal.total >= 1 && journal.pending === 0
  }, { timeout: 120000, intervals: [500, 1000, 2000] }).toBe(true)
}
async function capture(name) {
  await expect(page.locator('.toast-message')).not.toBeVisible({ timeout: 7000 })
  await page.evaluate(() => document.fonts.ready.then(() => undefined))
  await page.screenshot({ path: join(screenshots, name), fullPage: true })
}
async function closeDialog() { await page.getByRole('dialog').getByRole('button', { name: 'Close', exact: true }).first().click() }
async function fillNameAndIdentifier(modal, name, id) {
  const nameInput = modal.getByLabel('Name', { exact: true })
  const identifier = modal.getByLabel('Identifier', { exact: true })
  await nameInput.fill(name)
  // Name blur renders the suggested identifier. Let that render finish before
  // selecting and replacing its contents with this fixture's recovery namespace.
  await nameInput.press('Tab')
  await expect(identifier).not.toHaveValue('')
  await identifier.fill(id)
  await expect(identifier).toHaveValue(id)
}
async function addConnection(id, name, database, source, serverId = replicationId) {
  await page.getByRole('button', { name: 'Add connection', exact: true }).first().click()
  const modal = page.getByRole('dialog')
  await fillNameAndIdentifier(modal, name, id)
  await modal.getByLabel('Connector', { exact: true }).selectOption('MYSQL')
  await modal.getByLabel('Host', { exact: true }).fill('127.0.0.1')
  await modal.getByLabel('Port', { exact: true }).fill(port)
  await modal.getByLabel('Database', { exact: true }).fill(database)
  await modal.getByLabel('Table / collection', { exact: true }).fill('items')
  await modal.getByLabel('Username', { exact: true }).fill(user)
  await modal.getByLabel('Password', { exact: true }).fill(password)
  await modal.getByLabel('TLS mode', { exact: true }).selectOption(process.env.CDC_UI_DB_SSL_MODE || 'REQUIRED')
  if (source) await modal.getByLabel('Replication client ID (source)', { exact: true }).fill(String(serverId))
  await modal.getByRole('button', { name: 'Save connection', exact: true }).click()
  await expect(modal).not.toBeVisible({ timeout: 30000 })
  const card = page.locator('.connection-card').filter({ has: page.getByRole('heading', { name, exact: true }) })
  await expect(card).toBeVisible()
  await card.getByRole('button', { name: source ? 'Test as source' : 'Test as destination', exact: true }).click()
  await expect(page.getByRole('dialog').getByText('Connection preflight passed', { exact: true })).toBeVisible({ timeout: 30000 })
  await closeDialog()
}
async function createTask(id, name, source, sink, screenshot = false) {
  await page.getByRole('button', { name: 'New task', exact: true }).first().click()
  const modal = page.getByRole('dialog')
  await fillNameAndIdentifier(modal, name, id)
  await modal.getByLabel('Source', { exact: true }).selectOption(source)
  await modal.getByLabel('Destination', { exact: true }).selectOption(sink)
  await modal.getByLabel('Capture mode', { exact: true }).selectOption('initial')
  await modal.getByRole('button', { name: 'Continue', exact: true }).click()
  await modal.getByRole('button', { name: 'Discover fields', exact: true }).click()
  await expect(modal.getByLabel('Source field 1', { exact: true })).toHaveValue('id', { timeout: 30000 })
  await expect(modal.getByLabel('Include id', { exact: true })).toBeDisabled()
  if (screenshot) await capture('mapping.png')
  await modal.getByRole('button', { name: 'Continue', exact: true }).click()
  await modal.getByRole('button', { name: 'Create task', exact: true }).click()
  await expect(modal).not.toBeVisible({ timeout: 30000 })
  await expect(taskRow(id)).toBeVisible()
}
try {
  await page.goto(base, { waitUntil: 'networkidle' })
  await expect(page.getByRole('heading', { name: 'Welcome to your data workspace' })).toBeVisible()
  await capture('login.png')
  await page.getByLabel('Administrator token', { exact: true }).fill(token)
  await page.getByRole('button', { name: 'Open workspace', exact: true }).click()
  await expect(page.getByRole('heading', { name: 'Your data, in sync.' })).toBeVisible({ timeout: 30000 })
  await page.getByRole('navigation').getByRole('button', { name: 'Connections', exact: true }).click()
  await addConnection(sourceId, 'UI acceptance source', sourceDatabase, true)
  await addConnection(sinkId, 'UI acceptance destination', targetDatabase, false)
  if (secondTargetDatabase) {
    await addConnection(secondSourceId, 'UI concurrent source', sourceDatabase, true, replicationId + 1)
    await addConnection(secondSinkId, 'UI concurrent destination', secondTargetDatabase, false)
  }
  await capture('connections.png')
  const listed = await api('/connections')
  const persisted = listed.filter(item => [sourceId, sinkId].includes(item.id))
  expect(persisted).toHaveLength(2)
  expect(JSON.stringify(persisted)).not.toContain(password)
  expect(persisted.every(item => item.configuredSecrets.includes('password'))).toBe(true)
  // Editing without a new secret must preserve the server-side credential.
  const sourceCard = page.locator('.connection-card').filter({ has: page.getByRole('heading', { name: 'UI acceptance source', exact: true }) })
  await sourceCard.getByRole('button', { name: 'Edit connection UI acceptance source', exact: true }).click()
  await expect(page.getByRole('dialog').getByLabel('Password', { exact: true })).toHaveValue('')
  await page.getByRole('dialog').getByRole('button', { name: 'Save connection', exact: true }).click()
  await expect(page.getByRole('dialog')).not.toBeVisible({ timeout: 30000 })
  await page.getByRole('navigation').getByRole('button', { name: /^Sync tasks/ }).click()
  await createTask(taskId, 'UI acceptance pipeline', sourceId, sinkId, true)
  if (secondTargetDatabase) await createTask(secondTaskId, 'UI concurrent pipeline', secondSourceId, secondSinkId)
  const row = taskRow(taskId)
  await expect(row).toBeVisible()
  await expect(row.locator('.route-endpoint')).toHaveCount(2)
  await capture('tasks.png')
  await row.getByRole('button', { name: 'Details UI acceptance pipeline', exact: true }).click()
  const modal = page.getByRole('dialog')
  await modal.getByRole('button', { name: 'Validate', exact: true }).click()
  await expect(modal.getByRole('heading', { name: 'Source schema', exact: true })).toBeVisible({ timeout: 30000 })
  await modal.getByRole('button', { name: 'Start', exact: true }).click()
  await waitState(['CAPTURING', 'STREAMING', 'RUNNING'])
  await waitDelivered()
  await refresh()
  await closeDialog()
  if (secondTargetDatabase) {
    await taskRow(secondTaskId).getByRole('button', { name: 'Start UI concurrent pipeline', exact: true }).click()
    await waitState(['CAPTURING', 'STREAMING', 'RUNNING'], secondTaskId)
    await waitDelivered(secondTaskId)
    expect(['CAPTURING', 'STREAMING', 'RUNNING']).toContain((await task()).state)
    await refresh()
    await capture('concurrent-tasks.png')
  }
  await page.getByRole('navigation').getByRole('button', { name: 'Overview', exact: true }).click()
  await capture('overview.png')
  await page.getByRole('navigation').getByRole('button', { name: /^Sync tasks/ }).click()
  await taskRow(taskId).getByRole('button', { name: 'Pause UI acceptance pipeline', exact: true }).click()
  await waitState(['PAUSED'])
  await taskRow(taskId).getByRole('button', { name: 'Start UI acceptance pipeline', exact: true }).click()
  await waitState(['CAPTURING', 'STREAMING', 'RUNNING'])
  await taskRow(taskId).getByRole('button', { name: 'Pause UI acceptance pipeline', exact: true }).click()
  await waitState(['PAUSED'])
  if (secondTargetDatabase) {
    expect(['CAPTURING', 'STREAMING', 'RUNNING']).toContain((await task(secondTaskId)).state)
    await taskRow(secondTaskId).getByRole('button', { name: 'Pause UI concurrent pipeline', exact: true }).click()
    await waitState(['PAUSED'], secondTaskId)
  }
  await taskRow(taskId).getByRole('button', { name: 'Details UI acceptance pipeline', exact: true }).click()
  await page.getByRole('dialog').getByRole('button', { name: 'Compare data', exact: true }).click()
  await page.getByRole('dialog').getByLabel('Source writes are stopped and the task has finished delivering.', { exact: true }).check()
  const comparisonResponse = page.waitForResponse(response => response.url().endsWith(`/api/tasks/${taskId}/compare`) && response.request().method() === 'POST')
  await page.getByRole('dialog').getByRole('button', { name: 'Run comparison', exact: true }).click()
  const comparison = await (await comparisonResponse).json()
  expect(comparison.complete).toBe(true)
  expect(comparison.consistent).toBe(true)
  expect(comparison.sourceCount).toBe(1)
  expect(comparison.targetCount).toBe(1)
  await expect(page.getByRole('dialog').getByText('Mapped data matches', { exact: true })).toBeVisible()
  await expect(page.getByTestId('comparison-source-count')).toHaveText('1')
  await expect(page.getByTestId('comparison-target-count')).toHaveText('1')
  await page.getByRole('dialog').getByText('Detailed result (JSON)', { exact: true }).click()
  await expect(page.getByRole('dialog').locator('pre')).toBeVisible()
  await page.getByRole('dialog').getByText('Detailed result (JSON)', { exact: true }).click()

  await capture('comparison.png')
  await closeDialog()
  // Real browser batch workflow reuses the saved endpoint credentials, without cloning connections.
  await page.getByRole('button',{name:'Batch create',exact:true}).click()
  const batchDialog=page.getByRole('dialog')
  await batchDialog.getByLabel('Task group',{exact:true}).fill('Batch fixture')
  const batchPrefix=prefix+'-batch'
  await batchDialog.getByLabel('Task ID prefix',{exact:true}).fill(batchPrefix)
  await batchDialog.getByLabel('Source',{exact:true}).selectOption(sourceId)
  await batchDialog.getByLabel('Destination',{exact:true}).selectOption(sinkId)
  await batchDialog.getByLabel('Replication client ID (source)',{exact:true}).fill(String(replicationId+20))
  await batchDialog.getByLabel('Filter resource names',{exact:true}).fill('batch_')
  await batchDialog.getByRole('button',{name:'Discover full namespace',exact:true}).click()
  await expect(batchDialog.locator('.batch-table tbody tr')).toHaveCount(2,{timeout:30000})
  await batchDialog.getByRole('button',{name:'Fill missing target names',exact:true}).click()
  await batchDialog.getByLabel('Select all',{exact:true}).check()
  await capture('batch-create.png')
  await batchDialog.getByRole('button',{name:'Create selected tasks',exact:true}).click()
  await expect(batchDialog.getByRole('heading',{name:'Batch operation results',exact:true})).toBeVisible({timeout:30000})
  await expect(batchDialog.getByText('2 accepted · 0 failed',{exact:true})).toBeVisible()
  await closeDialog()
  await expect(page.getByLabel('Task group',{exact:true})).toHaveValue('group:Batch fixture')
  await page.getByLabel('Select current results',{exact:true}).check()
  await page.getByRole('button',{name:'Prepare target tables',exact:true}).click()
  await expect(batchDialog.getByRole('heading',{name:'Target structure review',exact:true})).toBeVisible()
  const missingRow=batchDialog.locator('.structure-list tbody tr').filter({hasText:batchPrefix+'-2'})
  await expect(missingRow.getByText('Missing table',{exact:true})).toBeVisible({timeout:30000})
  await batchDialog.getByRole('button',{name:'Select all eligible missing tables',exact:true}).click()
  await missingRow.getByRole('button').click()
  await expect(batchDialog.locator('.structure-sql')).toContainText('CREATE TABLE')
  await expect(batchDialog.getByRole('button',{name:'Create selected missing tables',exact:true})).toBeDisabled()
  await batchDialog.getByLabel('I reviewed the selected CREATE TABLE statements and authorize creating only these missing tables.',{exact:true}).check()
  await capture('structure-review.png')
  await batchDialog.getByRole('button',{name:'Create selected missing tables',exact:true}).click()
  await expect(missingRow.getByText('Created',{exact:true})).toBeVisible({timeout:30000})
  await closeDialog()
  await page.getByRole('button',{name:'Start selected',exact:true}).click()
  await batchDialog.getByRole('button',{name:'Start selected',exact:true}).click()
  await expect(batchDialog.getByText('2 accepted · 0 failed',{exact:true})).toBeVisible({timeout:30000})
  await closeDialog()
  await waitDelivered(batchPrefix+'-1');await waitDelivered(batchPrefix+'-2')
  await page.getByLabel('Select current results',{exact:true}).check()
  await page.getByRole('button',{name:'Assign group',exact:true}).click()
  await batchDialog.getByLabel('Task group',{exact:true}).fill('Batch verified')
  await batchDialog.getByRole('button',{name:'Assign group',exact:true}).click()
  await expect(batchDialog.getByText('2 accepted · 0 failed',{exact:true})).toBeVisible({timeout:30000})
  await closeDialog()
  await page.getByLabel('Task group',{exact:true}).selectOption('group:Batch verified')
  await expect(page.locator('.task-table tbody tr')).toHaveCount(2)
  await page.getByLabel('Select current results',{exact:true}).check()
  await page.getByRole('button',{name:'Pause selected',exact:true}).click()
  await batchDialog.getByRole('button',{name:'Pause selected',exact:true}).click()
  await expect(batchDialog.getByText('2 accepted · 0 failed',{exact:true})).toBeVisible({timeout:30000})
  await closeDialog()
  await waitState(['PAUSED'],batchPrefix+'-1');await waitState(['PAUSED'],batchPrefix+'-2')
  await capture('batch-group.png')
  await taskRow(batchPrefix+'-1').getByRole('button',{name:/^Details /}).click()
  await batchDialog.getByRole('button',{name:'Edit task',exact:true}).click()
  await expect(batchDialog.getByLabel('Name',{exact:true})).toBeVisible()
  await batchDialog.getByLabel('Name',{exact:true}).fill('Renamed batch pipeline')
  await batchDialog.getByRole('button',{name:'Save task',exact:true}).click()
  await expect(batchDialog.getByRole('heading',{name:'Renamed batch pipeline',exact:true})).toBeVisible({timeout:30000})
  await batchDialog.getByRole('button',{name:'Copy task',exact:true}).click()
  await expect(batchDialog.getByLabel('Identifier',{exact:true})).toHaveValue(batchPrefix+'-1-copy')
  await batchDialog.getByLabel('Destination',{exact:true}).selectOption(sinkId)
  await batchDialog.getByLabel('Target resource',{exact:true}).fill('items')
  await batchDialog.getByLabel('Replication client ID (source)',{exact:true}).fill(String(replicationId+90))
  await capture('copy-task.png')
  await batchDialog.getByRole('button',{name:'Copy task',exact:true}).click()
  await expect(batchDialog.getByRole('heading',{name:'Renamed batch pipeline (copy)',exact:true})).toBeVisible({timeout:30000})
  await expect.poll(async()=> (await task(batchPrefix+'-1-copy'))?.state).toBe('DRAFT')
  await closeDialog()
  await taskRow(batchPrefix+'-1').getByRole('button',{name:/^Details /}).click()
  await page.getByRole('dialog').getByText('Automatic recovery',{exact:true}).click()
  await expect(page.getByRole('dialog').getByLabel('Enable automatic recovery',{exact:true})).toBeVisible({timeout:30000})
  await page.getByRole('dialog').getByLabel('Enable automatic recovery',{exact:true}).check()
  await page.getByRole('dialog').getByLabel('Maximum automatic restarts',{exact:true}).fill('2')
  await page.getByRole('dialog').getByLabel('Initial retry delay (seconds)',{exact:true}).fill('15')
  await page.getByRole('dialog').getByRole('button',{name:'Save recovery policy',exact:true}).click()
  await expect(page.getByRole('dialog').getByText('Recovery policy saved',{exact:true})).toBeVisible({timeout:30000})
  expect((await api('/tasks/'+batchPrefix+'-1/recovery')).policy).toEqual({enabled:true,maxAttempts:2,initialDelaySeconds:15})
  await capture('recovery-policy.png')
  await closeDialog()
  await page.getByRole('navigation').getByRole('button',{name:'Operations',exact:true}).click()
  await expect(page.getByRole('heading',{name:'Operations center',exact:true})).toBeVisible()
  await expect(page.getByRole('heading',{name:'Historical throughput',exact:true})).toBeVisible()
  await page.getByLabel('History range',{exact:true}).selectOption('60')
  await page.getByLabel('Task scope',{exact:true}).selectOption(batchPrefix+'-1')
  await expect(page.getByRole('heading',{name:/Task alerts/})).toBeVisible()
  await page.getByLabel('Open alerts only',{exact:true}).uncheck()
  await expect(page.getByRole('heading',{name:'External alert delivery',exact:true})).toBeVisible()
  await expect(page.locator('.notification-summary')).toContainText('Disabled')
  await capture('operations.png')
  await page.getByRole('navigation').getByRole('button',{name:/^Sync tasks/}).click()
  await page.getByLabel('Task group',{exact:true}).selectOption('')
  await page.getByRole('button', { name: '中文', exact: true }).click()
  await expect(page.getByRole('heading', { name: '单向同步任务', exact: true })).toBeVisible()
  await page.setViewportSize({ width: 390, height: 844 })
  await page.getByRole('button', { name: '工作空间', exact: true }).click()
  await page.getByRole('navigation').getByRole('button', { name: '概览', exact: true }).click()
  await expect(page.getByRole('heading', { name: '数据同步，清晰可见。', exact: true })).toBeVisible()
  // Navigation closes with a CSS transition; the heading appears before the
  // drawer finishes leaving the viewport. Verify the unobscured final layout.
  await expect.poll(() => page.locator('.sidebar').evaluate(element => element.getBoundingClientRect().right), { timeout: 5000 }).toBeLessThanOrEqual(0)
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1)).toBe(true)
  const mobileTask = page.locator('.task-table tbody tr').filter({ has: page.getByText(taskId, { exact: true }) })
  await expect(mobileTask.locator('.route-endpoint')).toHaveCount(2)
  await expect(mobileTask.locator('.row-actions')).toBeVisible()
  expect(await page.locator('.task-table').evaluate(table => table.scrollWidth <= table.parentElement.clientWidth + 1)).toBe(true)
  expect(await mobileTask.locator('.row-actions').evaluate(actions => actions.getBoundingClientRect().right <= window.innerWidth)).toBe(true)

  await capture('mobile-zh.png')
  const html = await page.content()
  expect(html).not.toContain(password)
  expect(html).not.toContain(token)
  expect(errors).toEqual([])
  console.log(`Real UI acceptance passed: authenticated login, protected connections, preflight, field wizard, MySQL snapshot, pause/resume${secondTargetDatabase ? ', concurrent tasks with separate replication identities' : ''}, exact comparison, EN/ZH, mobile layout and no browser errors.`)
} catch (error) {
  // Preserve useful UI failure evidence without serializing credential values.
  const redact = text => String(text).replaceAll(password, '[redacted]').replaceAll(token, '[redacted]')
  try {
    await page.screenshot({ path: join(screenshots, 'failure.png'), fullPage: true })
    const controls = await page.locator('select').evaluateAll(elements => elements.map(element => ({
      ariaLabel: element.getAttribute('aria-label'),
      labels: Array.from(element.labels || []).map(label => label.textContent),
      disabled: element.disabled,
      choices: Array.from(element.options).map(option => option.text),
    })))
    writeFileSync(join(screenshots, 'failure-controls.json'), redact(JSON.stringify({ controls, browserErrors: errors }, null, 2)))
  } catch { /* Reporting must not hide the original acceptance failure. */ }
  throw new Error(redact(error?.stack || error))
} finally { await browser.close() }
