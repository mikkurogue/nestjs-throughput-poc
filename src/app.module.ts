import { Controller, Get, Module, OnApplicationShutdown } from '@nestjs/common';
import { ModuleRef } from '@nestjs/core';
import { Pool, types } from 'pg';
import { azureConfig, databaseUrl } from './config';
import { ChudsController } from './http/chuds.controller';
import { IngestController } from './http/ingest.controller';
import { UploadController } from './http/upload.controller';
import { Blobs } from './services/blob';
import { IngestService } from './services/ingest.service';

// bigint ids as JSON numbers (like the Rust i64); `timestamp without time zone` columns hold UTC.
types.setTypeParser(types.builtins.INT8, (value) => Number(value));
types.setTypeParser(types.builtins.TIMESTAMP, (value) => new Date(value.replace(' ', 'T') + 'Z'));

const NEST_VERSION: string = require('@nestjs/core/package.json').version;

@Controller()
class AppController {
  @Get('version')
  version() {
    return { nestjs: NEST_VERSION, node: process.versions.node };
  }

  @Get('up')
  up() {
    return { status: 'up' };
  }
}

@Module({
  controllers: [AppController, ChudsController, UploadController, IngestController],
  providers: [
    { provide: Pool, useFactory: () => new Pool({ connectionString: databaseUrl(), max: Number(process.env.DATABASE_POOL_MAX ?? 10) }) },
    { provide: Blobs, useFactory: () => new Blobs(azureConfig()) },
    IngestService,
  ],
  exports: [Pool, Blobs, IngestService],
})
export class AppModule implements OnApplicationShutdown {
  constructor(private readonly moduleRef: ModuleRef) {}

  async onApplicationShutdown() {
    await this.moduleRef.get(Pool).end();
  }
}
