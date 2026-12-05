import path from "node:path";
import type { fauxProvider } from "@earendil-works/pi-ai";
import {
	createAgentSession, DefaultResourceLoader, ModelRuntime, SessionManager, SettingsManager, type ExtensionFactory,
} from "@earendil-works/pi-coding-agent";

export async function createFixtureSession(
	cwd: string, agentDir: string, actor: ReturnType<typeof fauxProvider>, tools: string[],
	extensionFactories: ExtensionFactory[],
) {
	const settingsManager = SettingsManager.inMemory({}, { projectTrusted: true });
	const resourceLoader = new DefaultResourceLoader({ cwd, agentDir, settingsManager, noExtensions: true, extensionFactories });
	await resourceLoader.reload();
	const modelRuntime = await ModelRuntime.create({
		authPath: path.join(agentDir, "auth.json"), modelsPath: null, refreshOnCreate: false,
	});
	modelRuntime.registerNativeProvider(actor.provider);
	const { session } = await createAgentSession({
		cwd, agentDir, model: actor.getModel(), modelRuntime, tools,
		settingsManager, resourceLoader, sessionManager: SessionManager.inMemory(cwd),
	});
	return { session, settingsManager, modelRuntime };
}

export const printMode = { mode: "print", onError(error: unknown) { throw error; } } as const;
