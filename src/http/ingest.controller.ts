import {
  Body,
  Controller,
  Get,
  HttpCode,
  NotFoundException,
  Param,
  Post,
  UnprocessableEntityException,
} from '@nestjs/common';
import { IngestError } from '../services/ingest-error';
import { IngestService, IngestStatus } from '../services/ingest.service';
import { parseJob } from '../services/job';
import { defaultConfig, detectFileType } from '../services/pg-copy';

interface NewIngest {
  /** Blob path of a completed upload (from the upload response). */
  blob?: unknown;
  /** `csv` or `xlsx`; defaults to the blob name's extension. */
  type?: unknown;
  /** Worksheet to convert, xlsx only. */
  sheet?: unknown;
  /** The ingest job: target table, column mapping, delimiter, quote style. */
  job?: unknown;
}

@Controller('ingest')
export class IngestController {
  constructor(private readonly ingests: IngestService) {}

  /** Queue the ingest of a previously uploaded blob; poll `GET /api/ingest/:id`. */
  @Post()
  @HttpCode(202)
  store(@Body() input: NewIngest) {
    if (typeof input?.blob !== 'string' || input.blob === '') {
      throw new UnprocessableEntityException('the `blob` field is required.');
    }
    const blob = input.blob;

    const fileName = blob.slice(blob.lastIndexOf('/') + 1);
    const fileType = detectFileType(typeof input.type === 'string' ? input.type : null, fileName);
    if (!fileType) {
      throw new UnprocessableEntityException('cannot determine the file type; pass `type: "csv"` or `type: "xlsx"`');
    }

    let job;
    try {
      job = parseJob(input.job);
    } catch (error) {
      if (error instanceof IngestError) throw new UnprocessableEntityException(error.message);
      throw error;
    }
    const contract = blob.split('/')[0];
    if (contract) job.tenantId = contract;

    const config = defaultConfig(blob, fileType);
    if (typeof input.sheet === 'number' && Number.isInteger(input.sheet) && input.sheet >= 0) {
      config.sheetIndex = input.sheet;
    }

    return { ingest_id: this.ingests.spawn(config, job), status: 'queued' };
  }

  @Get(':ingestId')
  show(@Param('ingestId') ingestId: string): IngestStatus {
    const status = this.ingests.status(ingestId);
    if (!status) throw new NotFoundException();
    return status;
  }
}
