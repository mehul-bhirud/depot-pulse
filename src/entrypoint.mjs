const role = process.env.COMPONENT ?? 'web';
if (role === 'web') {
  const { startServer } = await import('./server.mjs');
  startServer();
} else {
  const { runPipeline } = await import('./pipeline.mjs');
  await runPipeline(role);
}
