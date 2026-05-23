import { pool, logDb } from './database.js';

type ClientGetter = () => any;
type Emitter = (event: string, data: any) => void;

let timer: ReturnType<typeof setInterval> | null = null;

export function startScheduler(getClient: ClientGetter, emit: Emitter): void {
  if (timer) clearInterval(timer);
  timer = setInterval(() => tick(getClient, emit), 30_000);
  tick(getClient, emit);
}

export function stopScheduler(): void {
  if (timer) { clearInterval(timer); timer = null; }
}

async function tick(getClient: ClientGetter, emit: Emitter): Promise<void> {
  const client = getClient();
  if (!client) return;

  let rows: any[];
  try {
    [rows] = await pool.execute(
      'SELECT * FROM triggers WHERE is_active = 1 AND next_run_at <= NOW()'
    ) as [any[], any];
  } catch (e) {
    console.error('[Scheduler] query error:', e);
    return;
  }

  for (const t of rows) {
    let status = 'sent';
    let errMsg: string | null = null;

    try {
      await client.sendMessage(t.chat_id, t.message);
      console.log(`[Scheduler] Trigger ${t.id} sent to ${t.chat_id}`);
    } catch (e: any) {
      status = 'failed';
      errMsg = e?.message ?? String(e);
      console.error(`[Scheduler] Trigger ${t.id} failed:`, errMsg);
    }

    await pool.execute(
      'INSERT INTO trigger_logs (trigger_id, status, error_message) VALUES (?, ?, ?)',
      [t.id, status, errMsg]
    ).catch(e => console.error('[Scheduler] mysql log error:', e));

    try {
      logDb.prepare(
        'INSERT INTO sent_logs (trigger_id, trigger_name, chat_id, message, status, error) VALUES (?, ?, ?, ?, ?, ?)'
      ).run(t.id, t.name, t.chat_id, t.message, status, errMsg);
    } catch (e) { console.error('[Scheduler] sqlite log error:', e); }

    const nextRun = new Date(new Date(t.next_run_at).getTime() + t.interval_seconds * 1000);
    const endAt   = new Date(t.end_at);

    if (nextRun >= endAt) {
      await pool.execute('UPDATE triggers SET is_active = 0 WHERE id = ?', [t.id])
        .catch(e => console.error('[Scheduler] deactivate error:', e));
    } else {
      const nextStr = new Date(nextRun.getTime() - nextRun.getTimezoneOffset() * 60000).toISOString().slice(0, 19).replace('T', ' ');
      await pool.execute('UPDATE triggers SET next_run_at = ? WHERE id = ?', [nextStr, t.id])
        .catch(e => console.error('[Scheduler] advance error:', e));
    }

    emit('trigger-fired', { triggerId: t.id, chatId: t.chat_id, status });
  }
}
