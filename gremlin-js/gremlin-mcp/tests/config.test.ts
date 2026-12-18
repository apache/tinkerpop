/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

/**
 * Tests for Effect-based configuration management and validation.
 */

import { Effect, Redacted, Option } from 'effect';
import { describe, it, expect, beforeEach } from '@jest/globals';
import { GREMLIN_VERSION, SERVER_INFO } from '../src/constants';
import { AppConfig, type AppConfigType } from '../src/config';

describe('Effect-based Configuration Management', () => {
  const originalEnv = process.env;

  beforeEach(() => {
    // Reset environment variables
    process.env = { ...originalEnv };
  });

  afterEach(() => {
    // Restore original environment
    process.env = originalEnv;
  });

  describe('AppConfig Effect', () => {
    it('should validate a complete configuration', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182/g';
      process.env.GREMLIN_MCP_USE_SSL = 'false';
      process.env.GREMLIN_MCP_USERNAME = 'testuser';
      process.env.GREMLIN_MCP_PASSWORD = 'testpass';
      process.env.GREMLIN_MCP_LOG_LEVEL = 'info';
      process.env.GREMLIN_MCP_IDLE_TIMEOUT = '300';
      process.env.GREMLIN_MCP_ENUM_DISCOVERY_ENABLED = 'true';
      process.env.GREMLIN_MCP_ENUM_CARDINALITY_THRESHOLD = '10';
      process.env.GREMLIN_MCP_ENUM_PROPERTY_DENYLIST = 'id,pk,name';
      process.env.GREMLIN_MCP_SCHEMA_INCLUDE_SAMPLE_VALUES = 'false';
      process.env.GREMLIN_MCP_SCHEMA_MAX_ENUM_VALUES = '10';
      process.env.GREMLIN_MCP_SCHEMA_INCLUDE_COUNTS = 'true';

      const result = await Effect.runPromise(AppConfig);

      expect(Option.isSome(result.gremlin.endpoint)).toBe(true);
      expect(result.gremlin.endpoint).toEqual(
        Option.some({ host: 'localhost', port: 8182, traversalSource: 'g' })
      );
      expect(result).toMatchObject({
        gremlin: {
          useSSL: false,
          idleTimeout: 300,
        },
        schema: {
          enumDiscoveryEnabled: true,
          enumCardinalityThreshold: 10,
          enumPropertyDenyList: ['id', 'pk', 'name'],
          includeSampleValues: false,
          maxEnumValues: 10,
          includeCounts: true,
        },
        logging: {
          level: 'info',
        },
        server: {
          name: SERVER_INFO.NAME,
          version: GREMLIN_VERSION,
        },
      });
      expect(result.gremlin.username).toEqual(Option.some('testuser'));
      expect(result.gremlin.password).toEqual(Option.some(Redacted.make('testpass')));
    });

    it('should handle minimal configuration with defaults', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182';

      const result = await Effect.runPromise(AppConfig);

      expect(result.gremlin.endpoint).toEqual(
        Option.some({ host: 'localhost', port: 8182, traversalSource: 'g' })
      );
      expect(result).toMatchObject({
        gremlin: {
          useSSL: false,
          idleTimeout: 300,
        },
        schema: {
          enumDiscoveryEnabled: true,
          enumCardinalityThreshold: 10,
          includeSampleValues: false,
          maxEnumValues: 10,
          includeCounts: false,
        },
        logging: {
          level: 'info',
        },
      });
    });

    it('should succeed with no GREMLIN_MCP_ENDPOINT (offline mode)', async () => {
      delete process.env.GREMLIN_MCP_ENDPOINT;

      const result = await Effect.runPromise(AppConfig);

      expect(result.gremlin.endpoint).toEqual(Option.none());
    });

    it('should parse boolean values correctly', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182';
      process.env.GREMLIN_MCP_USE_SSL = 'true';
      process.env.GREMLIN_MCP_ENUM_DISCOVERY_ENABLED = 'true';
      process.env.GREMLIN_MCP_SCHEMA_INCLUDE_SAMPLE_VALUES = 'true';
      process.env.GREMLIN_MCP_SCHEMA_INCLUDE_COUNTS = 'false';

      const result = await Effect.runPromise(AppConfig);

      expect(result.gremlin.useSSL).toBe(true);
      expect(result.schema.enumDiscoveryEnabled).toBe(true);
      expect(result.schema.includeSampleValues).toBe(true);
      expect(result.schema.includeCounts).toBe(false);
    });

    it('should parse endpoint with traversal source', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182/custom';

      const result = await Effect.runPromise(AppConfig);

      expect(result.gremlin.endpoint).toEqual(
        Option.some({ host: 'localhost', port: 8182, traversalSource: 'custom' })
      );
    });

    it('should parse comma-separated denylist', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182';
      process.env.GREMLIN_MCP_ENUM_PROPERTY_DENYLIST = 'id, pk, name, description';

      const result = await Effect.runPromise(AppConfig);

      expect(result.schema.enumPropertyDenyList).toEqual(['id', 'pk', 'name', 'description']);
    });

    it('should validate log level enum', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182';
      process.env.GREMLIN_MCP_LOG_LEVEL = 'debug';

      const result = await Effect.runPromise(AppConfig);

      expect(result.logging.level).toBe('debug');
    });

    it('should fail with invalid log level', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182';
      process.env.GREMLIN_MCP_LOG_LEVEL = 'invalid';

      await expect(Effect.runPromise(AppConfig)).rejects.toThrow();
    });

    it('should parse numeric values correctly', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182';
      process.env.GREMLIN_MCP_IDLE_TIMEOUT = '600';
      process.env.GREMLIN_MCP_ENUM_CARDINALITY_THRESHOLD = '20';
      process.env.GREMLIN_MCP_SCHEMA_MAX_ENUM_VALUES = '15';

      const result = await Effect.runPromise(AppConfig);

      expect(result.gremlin.idleTimeout).toBe(600);
      expect(result.schema.enumCardinalityThreshold).toBe(20);
      expect(result.schema.maxEnumValues).toBe(15);
    });

    it('should handle optional authentication fields', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182';
      process.env.GREMLIN_MCP_USERNAME = 'testuser';
      process.env.GREMLIN_MCP_PASSWORD = 'testpass';

      const result = await Effect.runPromise(AppConfig);

      expect(result.gremlin.username).toEqual(Option.some('testuser'));
      expect(result.gremlin.password).toEqual(Option.some(Redacted.make('testpass')));
    });

    it('should handle missing optional authentication fields', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182';
      delete process.env.GREMLIN_MCP_USERNAME;
      delete process.env.GREMLIN_MCP_PASSWORD;

      const result = await Effect.runPromise(AppConfig);

      expect(result.gremlin.username).toEqual(Option.none<string>());
      expect(result.gremlin.password).toEqual(Option.none<string>());
    });
  });

  describe('Error Handling', () => {
    it('should provide meaningful error for invalid endpoint format', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'invalid-endpoint';

      await expect(Effect.runPromise(AppConfig)).rejects.toThrow(/Invalid host:port format/);
    });

    it('should provide meaningful error for invalid port', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:invalid';

      await expect(Effect.runPromise(AppConfig)).rejects.toThrow(/Port must be a positive integer/);
    });

    it('should provide meaningful error for empty endpoint', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = '';

      await expect(Effect.runPromise(AppConfig)).rejects.toThrow();
    });

    it('should handle missing host or port', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = ':8182';

      await expect(Effect.runPromise(AppConfig)).rejects.toThrow(/Host and port are required/);
    });
  });

  describe('GREMLIN_MCP_TOOLS', () => {
    const groupsOf = async (value: string | undefined) => {
      if (value === undefined) {
        delete process.env.GREMLIN_MCP_TOOLS;
      } else {
        process.env.GREMLIN_MCP_TOOLS = value;
      }
      const result = await Effect.runPromise(AppConfig);
      return [...result.tools.groups];
    };

    it('selects every group when unset', async () => {
      expect(await groupsOf(undefined)).toEqual([
        'query',
        'schema',
        'docs',
        'translate',
        'validate',
      ]);
    });

    it('selects the listed groups, trimming each entry', async () => {
      expect(await groupsOf('query, schema')).toEqual(['query', 'schema']);
    });

    it('drops empty entries and allows duplicates', async () => {
      expect(await groupsOf('query,,schema')).toEqual(['query', 'schema']);
      expect(await groupsOf('validate,validate')).toEqual(['validate']);
    });

    it('rejects an unknown group, naming the valid groups', async () => {
      await expect(groupsOf('nope')).rejects.toThrow(
        "GREMLIN_MCP_TOOLS: unknown tool group 'nope'; valid groups are query, schema, docs, translate, validate"
      );
    });

    it('matches group names case-sensitively', async () => {
      await expect(groupsOf('Query')).rejects.toThrow(
        "GREMLIN_MCP_TOOLS: unknown tool group 'Query'"
      );
    });

    it('rejects a value that selects no group', async () => {
      const message =
        'GREMLIN_MCP_TOOLS is empty; valid groups are query, schema, docs, translate, validate, or leave it unset for all';
      await expect(groupsOf('')).rejects.toThrow(message);
      await expect(groupsOf(' , ')).rejects.toThrow(message);
    });
  });

  describe('Configuration Validation', () => {
    it('should validate all required configuration fields are present', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182/g';

      const result = await Effect.runPromise(AppConfig);

      // Check all required fields are present
      expect(Option.isSome(result.gremlin.endpoint)).toBe(true);
      expect(result.gremlin.useSSL).toBeDefined();
      expect(result.gremlin.idleTimeout).toBeDefined();
      expect(result.schema.enumDiscoveryEnabled).toBeDefined();
      expect(result.schema.enumCardinalityThreshold).toBeDefined();
      expect(result.schema.enumPropertyDenyList).toBeDefined();
      expect(result.schema.includeSampleValues).toBeDefined();
      expect(result.schema.maxEnumValues).toBeDefined();
      expect(result.schema.includeCounts).toBeDefined();
      expect(result.server.name).toBeDefined();
      expect(result.server.version).toBeDefined();
      expect(result.logging.level).toBeDefined();
    });

    it('should have correct default values', async () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182';

      const result = await Effect.runPromise(AppConfig);

      expect(result.gremlin.endpoint).toEqual(
        Option.some({ host: 'localhost', port: 8182, traversalSource: 'g' })
      );
      expect(result.gremlin.useSSL).toBe(false);
      expect(result.gremlin.idleTimeout).toBe(300);
      expect(result.schema.enumDiscoveryEnabled).toBe(true);
      expect(result.schema.enumCardinalityThreshold).toBe(10);
      expect(result.schema.includeSampleValues).toBe(false);
      expect(result.schema.maxEnumValues).toBe(10);
      expect(result.schema.includeCounts).toBe(false);
      expect(result.logging.level).toBe('info');
    });

    it('should use Effect for type-safe configuration access', () => {
      process.env.GREMLIN_MCP_ENDPOINT = 'localhost:8182';

      // Test that AppConfig is an Effect
      expect(Effect.isEffect(AppConfig)).toBe(true);

      // Test type compatibility
      const testEffect: Effect.Effect<AppConfigType, any> = AppConfig;
      expect(Effect.isEffect(testEffect)).toBe(true);
    });
  });
});
