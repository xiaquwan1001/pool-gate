#!/usr/bin/env node
import { main } from "./cli.ts";

try {
	const code = await main(process.argv.slice(2));
	process.exit(code ?? 0);
} catch (e: any) {
	console.error(`pool-signal: ${e?.stack || e}`);
	process.exit(1);
}
