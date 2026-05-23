import mysql2 from 'mysql2/promise';
import BetterSqlite3 from 'better-sqlite3';
import path from 'path';
import { fileURLToPath } from 'url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

export let pool: mysql2.Pool;

export const logDb = new BetterSqlite3(path.join(__dirname, '../triggers.db'));

logDb.exec(`
  CREATE TABLE IF NOT EXISTS sent_logs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    trigger_id   INTEGER NOT NULL,
    trigger_name TEXT    NOT NULL DEFAULT '',
    chat_id      TEXT    NOT NULL,
    message      TEXT    NOT NULL,
    sent_at      TEXT    NOT NULL DEFAULT (datetime('now','localtime')),
    status       TEXT    NOT NULL,
    error        TEXT
  )
`);

export async function initDb(): Promise<void> {
  const conn = await mysql2.createConnection({
    host: 'localhost',
    user: 'student',
    password: 'student',
  });
  await conn.execute('CREATE DATABASE IF NOT EXISTS whatsapp_bot');
  await conn.end();

  pool = mysql2.createPool({
    host: 'localhost',
    user: 'student',
    password: 'student',
    database: 'whatsapp_bot',
    waitForConnections: true,
    connectionLimit: 10,
    timezone: 'local',
  });

  await pool.execute(`
    CREATE TABLE IF NOT EXISTS triggers (
      id               INT          AUTO_INCREMENT PRIMARY KEY,
      name             VARCHAR(255) NOT NULL DEFAULT '',
      chat_id          VARCHAR(255) NOT NULL,
      chat_name        VARCHAR(255) NOT NULL DEFAULT '',
      message          TEXT         NOT NULL,
      interval_seconds INT          NOT NULL,
      end_at           DATETIME     NOT NULL,
      next_run_at      DATETIME     NOT NULL,
      is_active        TINYINT(1)   NOT NULL DEFAULT 1,
      created_at       DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `);

  await pool.execute(`
    CREATE TABLE IF NOT EXISTS trigger_logs (
      id            INT         AUTO_INCREMENT PRIMARY KEY,
      trigger_id    INT         NOT NULL,
      sent_at       DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP,
      status        VARCHAR(10) NOT NULL,
      error_message TEXT,
      FOREIGN KEY (trigger_id) REFERENCES triggers(id) ON DELETE CASCADE
    )
  `);

  console.log('[DB] MySQL + SQLite initialized');
}
