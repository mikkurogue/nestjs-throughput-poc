import { Body, Controller, Get, HttpCode, NotFoundException, Param, ParseIntPipe, Post, Query, UnprocessableEntityException } from '@nestjs/common';
import { Pool } from 'pg';

export interface Chud {
  id: number;
  name: string;
  created_at: Date;
  updated_at: Date;
}

const COLUMNS = 'id, name, created_at, updated_at';

@Controller('chuds')
export class ChudsController {
  constructor(private readonly pool: Pool) {}

  @Get()
  async index(@Query('name') name?: string): Promise<Chud[]> {
    const { rows } = name
      ? await this.pool.query<Chud>(`SELECT ${COLUMNS} FROM chuds WHERE name ILIKE $1 ORDER BY id`, [`%${name}%`])
      : await this.pool.query<Chud>(`SELECT ${COLUMNS} FROM chuds ORDER BY id`);
    return rows;
  }

  @Post()
  @HttpCode(200)
  async store(@Body() input: { name?: unknown }): Promise<Chud> {
    if (typeof input?.name !== 'string' || input.name === '') {
      throw new UnprocessableEntityException('the `name` field is required.');
    }
    const { rows } = await this.pool.query<Chud>(
      `INSERT INTO chuds (name, created_at, updated_at)
       VALUES ($1, now() AT TIME ZONE 'utc', now() AT TIME ZONE 'utc')
       RETURNING ${COLUMNS}`,
      [input.name],
    );
    return rows[0];
  }

  @Get(':id')
  async show(@Param('id', ParseIntPipe) id: number): Promise<Chud> {
    const { rows } = await this.pool.query<Chud>(`SELECT ${COLUMNS} FROM chuds WHERE id = $1`, [id]);
    if (!rows[0]) throw new NotFoundException();
    return rows[0];
  }
}
