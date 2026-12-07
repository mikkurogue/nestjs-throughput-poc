import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { AppModule } from './app.module';
import { MAX_JOB_BYTES } from './services/job';

export async function createApp(): Promise<NestExpressApplication> {
  // No default body parsers: the upload route reads the raw multipart stream itself.
  const app = await NestFactory.create<NestExpressApplication>(AppModule, {
    bodyParser: false,
    logger: ['log', 'warn', 'error'],
  });
  app.useBodyParser('json', { limit: MAX_JOB_BYTES + 64 * 1024 });
  app.setGlobalPrefix('api', { exclude: ['up'] });
  app.enableCors();
  app.enableShutdownHooks();
  return app;
}

if (require.main === module) {
  createApp()
    .then((app) => app.listen(Number(process.env.PORT ?? 8000), '127.0.0.1'))
    .catch((error) => {
      console.error(error);
      process.exit(1);
    });
}
