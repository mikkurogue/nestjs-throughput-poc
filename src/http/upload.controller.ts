import { randomUUID } from 'node:crypto';
import { BadRequestException, Controller, HttpCode, Param, Post, Query, Req, UnprocessableEntityException } from '@nestjs/common';
import busboy from 'busboy';
import type { Request } from 'express';
import { blobPath, BLOCK_SIZE, Blobs } from '../services/blob';
import { detectFileType, FileType } from '../services/pg-copy';

const FILE_FIELD = 'file';

export interface UploadResponse {
  upload_id: string;
  contract_id: string;
  blob: string;
  /** How the ingest step will interpret this file. */
  file_type: FileType;
  bytes: number;
  status: 'processing';
}

/**
 * Streams the multipart `file` part straight into blob storage. No body parser touches the
 * request: busboy hands over the file part as a stream, which `Blobs.upload` stages block by block.
 */
@Controller('upload')
export class UploadController {
  constructor(private readonly blobs: Blobs) {}

  @Post(':contractId')
  @HttpCode(200)
  store(
    @Param('contractId') contractId: string,
    @Query('type') type: string | undefined,
    @Req() request: Request,
  ): Promise<UploadResponse> {
    return new Promise((resolve, reject) => {
      let parser: busboy.Busboy;
      try {
        parser = busboy({ headers: request.headers, highWaterMark: BLOCK_SIZE, fileHwm: BLOCK_SIZE, limits: { files: 1 } });
      } catch (error) {
        return reject(new BadRequestException(`invalid multipart body: ${(error as Error).message}`));
      }

      let handled = false;

      parser.on('file', (name, file, info) => {
        if (name !== FILE_FIELD || handled) return file.resume();
        handled = true;

        const fileName = info.filename || 'upload';
        const fileType = detectFileType(type, fileName);
        if (!fileType) {
          file.resume();
          return reject(new UnprocessableEntityException('cannot determine the file type; pass `?type=csv` or `?type=xlsx`'));
        }

        // A client disconnect mid-stream fails the part, so the blob never commits.
        request.on('close', () => {
          if (!request.complete) file.destroy(new Error('client disconnected mid-upload'));
        });

        this.blobs
          .upload(blobPath(contractId, fileName), file, info.mimeType)
          .then((upload) =>
            resolve({
              upload_id: randomUUID(),
              contract_id: contractId,
              blob: upload.path,
              file_type: fileType,
              bytes: upload.bytes,
              status: 'processing',
            }),
          )
          .catch(reject);
      });

      parser.on('error', (error) => reject(new BadRequestException(`invalid multipart body: ${(error as Error).message}`)));
      parser.on('close', () => {
        if (!handled) reject(new UnprocessableEntityException('the `file` field is required.'));
      });

      request.pipe(parser);
    });
  }
}
