import { ApiProperty } from '@nestjs/swagger';
import { IsNotEmpty, IsString, MaxLength } from 'class-validator';

export class CreateTenantDto {
  @ApiProperty({ example: 'Acme Offices' })
  @IsString()
  @IsNotEmpty()
  @MaxLength(100)
  name: string;
}

export class CreatedTenantDto {
  @ApiProperty() id: string;
  @ApiProperty() name: string;
  @ApiProperty({
    description:
      'Shown only once. Send it as the x-api-key header. Only its hash is stored.',
  })
  apiKey: string;
}
