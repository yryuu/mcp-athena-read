#!/usr/bin/env node

import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import {
    CallToolRequestSchema,
    ListToolsRequestSchema,
    Tool,
} from '@modelcontextprotocol/sdk/types.js';
import { AthenaManager } from './athena.js';

// Environment variables
const REGION = process.env.ATHENA_REGION;
const OUTPUT_LOCATION = process.env.ATHENA_OUTPUT_LOCATION;
const CATALOG = process.env.ATHENA_CATALOG ?? 'AwsDataCatalog';
const PROFILE = process.env.ATHENA_PROFILE;

if (!REGION) {
    console.error('Error: ATHENA_REGION environment variable is required');
    process.exit(1);
}
if (!OUTPUT_LOCATION) {
    console.error('Error: ATHENA_OUTPUT_LOCATION environment variable is required (e.g. s3://your-bucket/athena-results/)');
    process.exit(1);
}

console.error(`MCP Athena Read Server starting (region: ${REGION}, output: ${OUTPUT_LOCATION}, catalog: ${CATALOG}${PROFILE ? `, profile: ${PROFILE}` : ''})`);

const athena = new AthenaManager(REGION, OUTPUT_LOCATION, CATALOG, PROFILE);

const server = new Server(
    {
        name: 'mcp-athena-read',
        version: '1.0.0',
    },
    {
        capabilities: {
            tools: {},
        },
    }
);

const tools: Tool[] = [
    {
        name: 'athena_list_tables',
        description: 'List all tables in the specified Athena database.',
        inputSchema: {
            type: 'object',
            properties: {
                database: {
                    type: 'string',
                    description: 'The name of the Athena database.',
                },
            },
            required: ['database'],
        },
    },
    {
        name: 'athena_get_table_schema',
        description: 'Get the schema (columns and partition keys) of a specific table in an Athena database.',
        inputSchema: {
            type: 'object',
            properties: {
                database: {
                    type: 'string',
                    description: 'The name of the Athena database.',
                },
                table: {
                    type: 'string',
                    description: 'The name of the table.',
                },
            },
            required: ['database', 'table'],
        },
    },
    {
        name: 'athena_query',
        description: 'Execute a SQL query on Athena and return the results. Two rules are enforced: (1) LIMIT clause is required. (2) If the table is partitioned, at least one partition key must be included in the WHERE clause to avoid full table scans.',
        inputSchema: {
            type: 'object',
            properties: {
                database: {
                    type: 'string',
                    description: 'The name of the Athena database to query against.',
                },
                sql: {
                    type: 'string',
                    description: 'The SQL query to execute.',
                },
                max_rows: {
                    type: 'number',
                    description: 'Maximum number of rows to return. Default is 100.',
                },
            },
            required: ['database', 'sql'],
        },
    },
];

server.setRequestHandler(ListToolsRequestSchema, async () => {
    return { tools };
});

server.setRequestHandler(CallToolRequestSchema, async (request) => {
    const { name, arguments: args } = request.params;

    try {
        switch (name) {
            case 'athena_list_tables': {
                const database = args?.database as string;
                const tables = await athena.listTables(database);
                return {
                    content: [
                        {
                            type: 'text',
                            text: JSON.stringify({ database, tables }, null, 2),
                        },
                    ],
                };
            }

            case 'athena_get_table_schema': {
                const database = args?.database as string;
                const table = args?.table as string;
                const schema = await athena.getTableSchema(database, table);
                return {
                    content: [
                        {
                            type: 'text',
                            text: JSON.stringify(schema, null, 2),
                        },
                    ],
                };
            }

            case 'athena_query': {
                const database = args?.database as string;
                const sql = args?.sql as string;
                const maxRows = (args?.max_rows as number) ?? 100;
                const result = await athena.runQuery(database, sql, maxRows);
                return {
                    content: [
                        {
                            type: 'text',
                            text: JSON.stringify(result, null, 2),
                        },
                    ],
                };
            }

            default:
                throw new Error(`Unknown tool: ${name}`);
        }
    } catch (error) {
        const errorMessage = error instanceof Error ? error.message : String(error);
        return {
            content: [
                {
                    type: 'text',
                    text: `Error: ${errorMessage}`,
                },
            ],
            isError: true,
        };
    }
});

async function main() {
    const transport = new StdioServerTransport();
    await server.connect(transport);
    console.error('MCP Athena Read Server running on stdio');
}

main().catch((error) => {
    console.error('Fatal error:', error);
    process.exit(1);
});
