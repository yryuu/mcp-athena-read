import {
    AthenaClient,
    ListTableMetadataCommand,
    GetTableMetadataCommand,
    StartQueryExecutionCommand,
    GetQueryExecutionCommand,
    GetQueryResultsCommand,
    QueryExecutionState,
    ColumnInfo,
    Row,
} from '@aws-sdk/client-athena';
import { fromIni } from '@aws-sdk/credential-providers';
import { NodeHttpHandler } from '@aws-sdk/node-http-handler';
import { HttpsProxyAgent } from 'https-proxy-agent';

export interface TableSchema {
    name: string;
    columns: { name: string; type: string; comment?: string }[];
    partitionKeys: { name: string; type: string; comment?: string }[];
}

export interface QueryResult {
    columns: string[];
    rows: Record<string, string>[];
    nextToken?: string;
}

export class AthenaManager {
    private client: AthenaClient;
    private outputLocation: string;
    private catalogName: string;

    constructor(region: string, outputLocation: string, catalogName: string = 'AwsDataCatalog', profile?: string) {
        const proxyUrl = process.env.HTTPS_PROXY || process.env.https_proxy ||
                         process.env.HTTP_PROXY  || process.env.http_proxy;
        const requestHandler = proxyUrl
            ? new NodeHttpHandler({ httpsAgent: new HttpsProxyAgent(proxyUrl) })
            : undefined;

        this.client = new AthenaClient({
            region,
            ...(profile ? { credentials: fromIni({ profile }) } : {}),
            ...(requestHandler ? { requestHandler } : {}),
        });
        this.outputLocation = outputLocation;
        this.catalogName = catalogName;
    }

    async listTables(database: string): Promise<string[]> {
        const tables: string[] = [];
        let nextToken: string | undefined;

        do {
            const command = new ListTableMetadataCommand({
                CatalogName: this.catalogName,
                DatabaseName: database,
                NextToken: nextToken,
            });
            const response = await this.client.send(command);
            for (const table of response.TableMetadataList ?? []) {
                if (table.Name) tables.push(table.Name);
            }
            nextToken = response.NextToken;
        } while (nextToken);

        return tables;
    }

    async getTableSchema(database: string, tableName: string): Promise<TableSchema> {
        const command = new GetTableMetadataCommand({
            CatalogName: this.catalogName,
            DatabaseName: database,
            TableName: tableName,
        });
        const response = await this.client.send(command);
        const meta = response.TableMetadata;

        return {
            name: tableName,
            columns: (meta?.Columns ?? []).map((c) => ({
                name: c.Name ?? '',
                type: c.Type ?? '',
                comment: c.Comment,
            })),
            partitionKeys: (meta?.PartitionKeys ?? []).map((c) => ({
                name: c.Name ?? '',
                type: c.Type ?? '',
                comment: c.Comment,
            })),
        };
    }

    private hasLimit(sql: string): boolean {
        return /\blimit\s+\d+/i.test(sql);
    }

    // Extract table names from FROM/JOIN clauses (handles schema.table and plain table)
    private extractTableNames(sql: string): string[] {
        const tables: string[] = [];
        // Match FROM/JOIN followed by optional schema.table or just table, ignoring subqueries
        const re = /\b(?:from|join)\s+(?:[`"\w]+\.)?([`"\w]+)/gi;
        let match;
        while ((match = re.exec(sql)) !== null) {
            const name = match[1].replace(/[`"]/g, '').toLowerCase();
            // skip keywords that can follow FROM (e.g. subquery start)
            if (name !== 'select') tables.push(name);
        }
        return [...new Set(tables)];
    }

    private async checkPartitionFilters(database: string, sql: string): Promise<void> {
        const tableNames = this.extractTableNames(sql);
        const sqlLower = sql.toLowerCase();

        for (const tableName of tableNames) {
            let schema: TableSchema;
            try {
                schema = await this.getTableSchema(database, tableName);
            } catch {
                continue; // テーブルが取得できない場合はスキップ
            }

            if (schema.partitionKeys.length === 0) continue;

            // WHERE句以降にパーティションキーが含まれるか確認
            const whereMatch = sqlLower.match(/\bwhere\b([\s\S]*?)(?:\blimit\b|$)/i);
            const whereClause = whereMatch ? whereMatch[1] : '';

            const missingKeys = schema.partitionKeys
                .map((k) => k.name.toLowerCase())
                .filter((key) => !whereClause.includes(key));

            if (missingKeys.length === schema.partitionKeys.length) {
                const keyList = schema.partitionKeys.map((k) => k.name).join(', ');
                throw new Error(
                    `Table "${tableName}" is partitioned by [${keyList}] but no partition filter was found in WHERE clause. ` +
                    `Add a filter like: WHERE year='2024' AND month='01' to avoid full table scan.`
                );
            }
        }
    }

    async runQuery(
        database: string,
        sql: string,
        maxRows: number = 100
    ): Promise<QueryResult> {
        if (!this.hasLimit(sql)) {
            throw new Error(
                'Query must include a LIMIT clause to prevent full table scans. ' +
                'Example: SELECT * FROM table LIMIT 100'
            );
        }

        await this.checkPartitionFilters(database, sql);

        const startCmd = new StartQueryExecutionCommand({
            QueryString: sql,
            QueryExecutionContext: { Database: database, Catalog: this.catalogName },
            ResultConfiguration: { OutputLocation: this.outputLocation },
        });
        const startRes = await this.client.send(startCmd);
        const executionId = startRes.QueryExecutionId;
        if (!executionId) throw new Error('Failed to start query execution');

        await this.waitForQuery(executionId);

        const resultsCmd = new GetQueryResultsCommand({
            QueryExecutionId: executionId,
            MaxResults: maxRows + 1, // +1 for header row
        });
        const resultsRes = await this.client.send(resultsCmd);

        const columnInfos: ColumnInfo[] = resultsRes.ResultSet?.ResultSetMetadata?.ColumnInfo ?? [];
        const allRows: Row[] = resultsRes.ResultSet?.Rows ?? [];

        const columns = columnInfos.map((c) => c.Name ?? '');
        const dataRows = allRows.slice(1);

        const rows = dataRows.map((row) => {
            const record: Record<string, string> = {};
            (row.Data ?? []).forEach((datum, i) => {
                record[columns[i] ?? `col${i}`] = datum.VarCharValue ?? '';
            });
            return record;
        });

        return {
            columns,
            rows,
            nextToken: resultsRes.NextToken,
        };
    }

    private async waitForQuery(executionId: string): Promise<void> {
        const MAX_WAIT_MS = 60_000;
        const POLL_INTERVAL_MS = 1_000;
        const start = Date.now();

        while (Date.now() - start < MAX_WAIT_MS) {
            const cmd = new GetQueryExecutionCommand({ QueryExecutionId: executionId });
            const res = await this.client.send(cmd);
            const state = res.QueryExecution?.Status?.State;

            if (state === QueryExecutionState.SUCCEEDED) return;
            if (state === QueryExecutionState.FAILED || state === QueryExecutionState.CANCELLED) {
                const reason = res.QueryExecution?.Status?.StateChangeReason ?? 'Unknown error';
                throw new Error(`Query ${state}: ${reason}`);
            }

            await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
        }

        throw new Error('Query timed out after 60 seconds');
    }
}
