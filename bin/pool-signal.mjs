#!/usr/bin/env -S node --disable-warning=ExperimentalWarning --disable-warning=DeprecationWarning
// npm 包的 bin 入口：注册「擦类型」loader，再 import 真正的 CLI（src/main.ts）。
// 原因见 wechat-gateway/bin/wechat-gateway.mjs：Node 拒绝剥离 node_modules 下 .ts 的类型。
import { isTypeScriptUnsupported, registerTsStrip } from "./ts-strip.mjs";

try {
	registerTsStrip(import.meta.url);
} catch (error) {
	if (isTypeScriptUnsupported(error)) {
		console.error(
			"pool-signal: 当前 Node 没有内置 TypeScript 支持（ERR_NO_TYPESCRIPT）。\n" +
				"请用官方 Node 构建（nodejs.org / fnm / pi 自带）运行。\n" +
				`当前可执行文件：${process.execPath}（${process.version}）`,
		);
		process.exit(78);
	}
	throw error;
}
await import("../src/main.ts");
