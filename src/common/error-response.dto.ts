import { ApiProperty } from '@nestjs/swagger';

// The body Nest's built-in exception filter sends for every HttpException, so
// /docs can show clients what a 4xx/5xx looks like. Documentation only: nothing
// constructs this class.
export class ErrorResponseDto {
  @ApiProperty({ example: 409 })
  statusCode: number;

  @ApiProperty({
    oneOf: [
      { type: 'string', example: 'device 0501A2B3 not found' },
      {
        type: 'array',
        items: { type: 'string' },
        example: ['eep must be one of the following values: ...'],
      },
    ],
    description: 'One message, or one per failed validation rule (400)',
  })
  message: string | string[];

  @ApiProperty({ example: 'Conflict' })
  error: string;
}
