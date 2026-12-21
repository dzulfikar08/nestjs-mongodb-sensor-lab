import { Controller, Get, ServiceUnavailableException } from '@nestjs/common';
import { MqttKafkaBridge } from './mqtt-kafka-bridge.js';

// Probes and counters for the bridge (no API, no docs).
@Controller()
export class BridgeController {
  constructor(private readonly bridge: MqttKafkaBridge) {}

  @Get('health')
  health() {
    return { status: 'ok' };
  }

  // Ready while connected to the MQTT broker.
  @Get('ready')
  ready() {
    if (!this.bridge.connected)
      throw new ServiceUnavailableException('not connected to MQTT');
    return { status: 'ok' };
  }

  @Get('stats')
  stats() {
    return this.bridge.stats;
  }
}
