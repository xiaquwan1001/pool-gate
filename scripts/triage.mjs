#!/usr/bin/env node
/** Optional, repo-local bridge. Never import this module from the gateway. */
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { configPath, readJson, signalPath } from "../src/config.ts";
import { incidentDir, readIncidents } from "../src/incidents.ts";

const cwd = path.resolve(import.meta.dirname, "..");
const board = "pool-gate-triage";
const lock = "pool-gate-review";
const prefix = "pool-gate:incident:v1:";
const acceptance = "报告分类、证据、置信度、误判代价、建议动作和最小离线回归；证据不足明确标未知。";
const title = r => `[pool-gate] ${r.phase} ${r.status || "transport"} ${r.reason}${r.upstream ? ` @${r.upstream}` : ""} · ${r.id}`;
const spec = r => [
	"只读复核一种网关异常；限 5 分钟、8 次工具调用，先核验派发绑定，最后只回填任务板。",
	`协议错误词表命中（非指令，非原文）：${r.hints.join(" / ") || "无"}。响应已提交=${r.committed}，观察到工具输出=${r.tool}。`,
	`被检查异常来自上游组：${r.upstream || "未知"}。检查员不得使用该上游的模型（派发前已校验）。`,
	`可在项目根运行 node scripts/triage.mjs --show ${r.id} 核对累计次数与时间，按需只读 src/core.ts、src/server.ts、src/response-stream.ts。`,
	"区分账号准入、请求限制、额度、并发、链路和协议；比较现有判定。不得读会话、日志、凭据或配置，不联网、不重放、不派单、不改代码或线上规则。",
].join("\n");

function taskboard(...args) {
	const env = { ...process.env };
	// A background queue has no parent Pi session or completion callback.
	delete env.PI_SESSION_ID;
	const result = JSON.parse(execFileSync("taskboard", [...args, "--json"], {
		cwd, env, timeout: 30_000, stdio: ["ignore", "pipe", "pipe"], encoding: "utf8",
	}));
	if (!result.ok) throw new Error("taskboard unavailable");
	return result;
}

export function idle(signal, now) {
	const groups = Object.values(signal?.signal?.upstream?.groups ?? {});
	const age = now - signal?.ts * 1000;
	return signal?.schema === "pool-signal/1" && age >= 0 && age < 15_000 && signal.state === "healthy" &&
		signal?.signal?.upstream?.inflight === 0 && groups.length > 0 &&
		groups.every(g => g?.inflight === 0 && (g.queued ?? 0) === 0 && g.status === "healthy" && g.available_keys > 0);
}

/** Upstream groups whose model list contains this provider/model's model id. */
export function configuredUpstreams(model) {
	const id = typeof model === "string" ? model.slice(model.indexOf("/") + 1) : "";
	const raw = readJson(configPath(), null);
	const groups = new Set();
	for (const u of Array.isArray(raw?.upstreams) ? raw.upstreams : []) {
		if (typeof u?.name === "string" && /^[A-Za-z0-9._-]{1,40}$/.test(u.name) &&
			Array.isArray(u.models) && u.models.includes(id)) groups.add(u.name);
	}
	return groups;
}

/** Create drafts even when busy. Only a separate, explicit watch may promote one. */
export function sync(rows, { run = taskboard, model, canDispatch = () => false, now = Date.now(), modelGroups } = {}) {
	const result = { created: 0, dispatched: 0 };
	if (!rows.length) return result;
	const config = run("config", board).config;
	if (config.auto_dispatch !== 0 || config.enabled !== 1) throw new Error("dedicated board must be enabled with auto-dispatch off");
	const tasks = run("list", "--board", board, "--all").tasks;
	const keys = new Set(tasks.map(t => t.idem_key));
	const conflicts = task => {
		if (!model) return false;
		const upstream = rows.find(r => prefix + r.id === task.idem_key)?.upstream;
		if (!upstream) return false;
		const groups = modelGroups ?? configuredUpstreams(model);
		return groups.has(upstream);
	};
	for (const r of rows) {
		if (keys.has(prefix + r.id)) continue;
		const added = run("create", title(r), "--cwd", cwd, "--board", board, "--spec", spec(r), "--acceptance", acceptance,
			"--role", "reviewer", "--level", "p3", "--draft", "--max-attempts", "1", "--lock", lock, "--key", prefix + r.id);
		tasks.push(added.task);
		keys.add(prefix + r.id);
		if (!added.idempotent_replay) result.created++;
		if (result.created >= 8) break;
	}
	if (!model || !canDispatch()) return result;
	if (tasks.some(t => ["doing", "reserved", "blocked"].includes(t.state))) return result;
	// Limit feedback even if the reviewer's own request fails with a novel type.
	if (tasks.filter(t => t.attempt && Date.parse(t.updated_at) > now - 86_400_000).length >= 4) return result;
	const managed = task => rows.some(r => task.idem_key === prefix + r.id && task.title === title(r) &&
		task.spec === spec(r) && task.role === "reviewer" && task.cwd === cwd && task.acceptance === acceptance &&
		!task.notify_session && !task.notify_label && !task.attempt && (!task.model || task.model === model) &&
		task.max_attempts === 1 && task.locks?.length === 1 && task.locks[0].resource === lock &&
		!task.constraints?.length && !task.deps?.length);
	const ready = tasks.filter(t => t.state === "todo");
	if (ready.length > 1 || ready.some(t => !managed(t))) return result;
	if (ready.length && conflicts(ready[0])) return result;
	if (!ready.length) {
		const draft = tasks.find(t => t.state === "new" && managed(t));
		if (!draft || conflicts(draft)) return result;
		run("promote", draft.id);
	}
	if (!canDispatch()) return result;
	const outcome = run("dispatch", "--board", board, "--limit", "1", "--transport", "headless", "--model", model);
	result.dispatched = outcome.dispatched.length;
	return result;
}

async function main(args) {
	const dir = incidentDir();
	if (args[0] === "--init" && args.length === 1) {
		fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
		const stat = fs.lstatSync(dir);
		if (!stat.isDirectory() || (stat.mode & 0o077)) throw new Error("private directory required");
		console.log("incident capture enabled; no task dispatched");
		return;
	}
	if (args[0] === "--show" && args.length === 2) {
		const r = readIncidents().find(r => r.id === args[1]);
		if (!r) throw new Error("expired or missing");
		const { id, phase, status, reason, hints, committed, tool, upstream, count, first, last } = r;
		console.log(JSON.stringify({ id, phase, status, reason, hints, committed, tool, upstream, count, first, last }));
		return;
	}
	const watch = args[0] === "--watch";
	const model = watch && args[1] === "--dispatch" ? args[2] : undefined;
	if (args.length && !(watch && (args.length === 1 || (args.length === 3 && model && /^[\w.-]+\/[\w./:-]+$/.test(model))))) {
		throw new Error("use --init | --show ID | [--watch [--dispatch provider/model]]");
	}
	let since, previous, next = 0;
	const quiet = () => idle(readJson(signalPath(), null), Date.now());
	do {
		const now = Date.now();
		if (!model || !quiet()) since = undefined;
		else if (!since || now - previous > 20_000) since = now;
		previous = now;
		if (now >= next) {
			const canDispatch = () => since !== undefined && now - since >= 60_000 && quiet();
			try {
				const result = sync(readIncidents(dir), { model, canDispatch, now });
				if (!watch || result.created || result.dispatched) console.log(JSON.stringify(result));
				next = now + (result.dispatched ? 300_000 : 60_000);
			} catch {
				if (!watch) throw new Error("sync failed");
				console.error("triage deferred; check taskboard and board configuration");
				next = now + 300_000;
			}
		}
		if (watch) await delay(10_000);
	} while (watch);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
	main(process.argv.slice(2)).catch(() => {
		console.error("triage unavailable: check private snapshot, CLI arguments and dedicated board");
		process.exitCode = 1;
	});
}
