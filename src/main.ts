#!/usr/bin/env node
// 数据面语法出错时仍须能请求回滚；控制客户端不导入候选代码。
const args = process.argv.slice(2);
try {
	const code = args[0] === "reload"
		? await (await import("./control.ts")).cmdReload(args.slice(1))
		: await (await import("./cli.ts")).main(args);
	process.exit(code ?? 0);
} catch (e: any) {
	console.error(`pool-gate: ${e?.stack || e}`);
	process.exit(1);
}
