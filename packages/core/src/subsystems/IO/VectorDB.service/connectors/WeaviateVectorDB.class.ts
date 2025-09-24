// src/subsystems/IO/VectorDB.service/connectors/WeaviateVectorDB.class.ts
// ==[ SRE: WeaviateVectorDB ]======================

import { ACL } from '@sre/Security/AccessControl/ACL.class';
import { IAccessCandidate, IACL, TAccessLevel } from '@sre/types/ACL.types';
import { AccessRequest } from '@sre/Security/AccessControl/AccessRequest.class';
import { AccessCandidate } from '@sre/Security/AccessControl/AccessCandidate.class';
import { SecureConnector } from '@sre/Security/SecureConnector.class';
import { VectorDBConnector, DeleteTarget } from '../VectorDBConnector';
import {
  DatasourceDto,
  IStorageVectorDataSource,
  IVectorDataSourceDto,
  QueryOptions,
  VectorsResultData,
} from '@sre/types/VectorDB.types';
import weaviate, { WeaviateClient, ApiKey } from 'weaviate-ts-client';
import { ConnectorService } from '@sre/Core/ConnectorsService';
import { Logger } from '@sre/helpers/Log.helper';
import { NKVConnector } from '@sre/IO/NKV.service/NKVConnector';
import { AccountConnector } from '@sre/Security/Account.service/AccountConnector';
import { CacheConnector } from '@sre/MemoryManager/Cache.service/CacheConnector';
import crypto from 'crypto';
import { TEmbeddings } from '../embed/BaseEmbedding';
import { EmbeddingsFactory } from '../embed';

const logger = Logger('Weaviate VectorDB');

export type WeaviateConfig = {
  url: string;
  apiKey?: string;
  className?: string;
  embeddings: TEmbeddings;
  clientOptions?: {
    timeout?: number;
    headers?: Record<string, string>;
  };
};

export class WeaviateVectorDB extends VectorDBConnector {
  public name = 'WeaviateVectorDB';
  public id = 'weaviate';
  private client: WeaviateClient;
  private className: string;
  private cache: CacheConnector;
  private accountConnector: AccountConnector;
  private nkvConnector: NKVConnector;
  public embedder: any;

  constructor(protected _settings: WeaviateConfig) {
    super(_settings);

    if (!_settings.url) {
      logger.warn('Missing Weaviate URL: returning empty Weaviate connector');
      this.client = null as any;
      this.className = 'SmythVector';
      this.accountConnector = ConnectorService.getAccountConnector();
      this.cache = ConnectorService.getCacheConnector();
      this.nkvConnector = ConnectorService.getNKVConnector();
      this.embedder = null as any;
      return;
    }

    const clientConfig: any = {
      scheme: _settings.url.startsWith('https') ? 'https' : 'http',
      host: _settings.url.replace(/^https?:\/\//, ''),
    };
    if (_settings.apiKey) clientConfig.apiKey = new ApiKey(_settings.apiKey);
    if (_settings.clientOptions) Object.assign(clientConfig, _settings.clientOptions);

    this.client = weaviate.client(clientConfig);
    this.className = _settings.className || 'SmythVector';

    this.accountConnector = ConnectorService.getAccountConnector();
    this.cache = ConnectorService.getCacheConnector();
    this.nkvConnector = ConnectorService.getNKVConnector();

    if (!_settings.embeddings.params) _settings.embeddings.params = { dimensions: 1536 };
    if (!_settings.embeddings.params?.dimensions) _settings.embeddings.params.dimensions = 1536;

    this.embedder = EmbeddingsFactory.create(_settings.embeddings.provider, _settings.embeddings);
  }

  // ============================================================
  // Helpers
  // ============================================================

  private asCandidate(ac: IAccessCandidate): AccessCandidate {
    return AccessCandidate.clone(ac as AccessCandidate);
  }

  private async ensureNamespaceExists(preparedNs: string): Promise<boolean> {
    const schema = await this.client.schema.getter().do();
    return !!schema.classes?.some((c: any) => c.class === preparedNs);
  }

  private datasourceKey(ns: string, id: string): string {
    return `vdb:${this.id}:ds:${ns}:${id}`;
  }
  // add inside the class (near your helpers)
  private coerceDS(
    obj: any,
    fallback: { id: string; namespace: string }
  ): IStorageVectorDataSource {
   return {
     id: obj?.id ?? fallback.id,
     namespace: obj?.namespace ?? fallback.namespace,
     connector: obj?.connector ?? this.id,
     metadata: (obj?.metadata ?? {}) as Record<string, any>,
     createdAt: typeof obj?.createdAt === 'string' ? obj.createdAt : new Date().toISOString(),
     updatedAt: typeof obj?.updatedAt === 'string' ? obj.updatedAt : new Date().toISOString(),
   };
  }


  // ============================================================
  // ACL Handling
  // ============================================================
  public async getResourceACL(resourceId: string, candidate: IAccessCandidate): Promise<ACL> {
    const ac = this.asCandidate(candidate);
    const acl = new ACL();
    acl.addAccess(ac.role, ac.id, TAccessLevel.Owner);
    return acl;
   }

  protected async getACL(candidate: IAccessCandidate, preparedNs: string): Promise<IACL | null> {
    const ac = this.asCandidate(candidate);
    try {
      const cacheKey = `acl:${preparedNs}:${ac.id}`;
      const cachedACL = await this.cache.requester(ac).get(cacheKey);
      if (cachedACL) return cachedACL as IACL;

      const exists = await this.ensureNamespaceExists(preparedNs);
      if (!exists) return null;

      const defaultACL = new ACL().addAccess(ac.role, ac.id, TAccessLevel.Owner);
      await this.cache.requester(ac).set(cacheKey, defaultACL.serializedACL, {}); // added 3rd arg
      return defaultACL.ACL;
    } catch (err: any) {
      throw new Error(`Failed to get ACL for namespace ${preparedNs}: ${err.message}`);
    }
  }

  // ============================================================
  // Core Operations
  // ============================================================

  @SecureConnector.AccessControl
  protected async search(
    acRequest: AccessRequest,
    namespace: string,
    query: string | number[],
    options: QueryOptions
  ): Promise<VectorsResultData> {
    const preparedNs = this.constructNsName(this.asCandidate(acRequest.candidate), namespace);
    if (!(await this.namespaceExists(acRequest, namespace))) return [];

    const searchVector = typeof query === 'string'
      ? await this.embedder.embed(query)
      : query;

    const topK = options.topK || 10;

    const searchResult = await this.client.graphql
      .get()
      .withClassName(preparedNs)
      .withFields('content metadata smyth_acl smyth_created_at _additional { id distance }')
      .withNearVector({ vector: searchVector })
      .withLimit(topK)
      .do();

    const rows = searchResult.data?.Get?.[preparedNs] ?? [];
    return rows.map((r: any) => ({
      id: r._additional.id,
      score: 1 - (r._additional.distance || 0),
      values: [],
      text: r.content || '',
      metadata: { content: r.content, ...(r.metadata || {}) },
    }));
  }

  @SecureConnector.AccessControl
  protected async insert(
    acRequest: AccessRequest,
    namespace: string,
    source: IVectorDataSourceDto | IVectorDataSourceDto[]
  ): Promise<string[]> {
    const ac = this.asCandidate(acRequest.candidate);
    const preparedNs = this.constructNsName(ac, namespace);
    await this.createNamespace(acRequest, namespace);

    const sources = Array.isArray(source) ? source : [source];
    const insertedIds: string[] = [];

    for (const dto of sources) {
      let vector: number[];
      let text = '';

      if (typeof dto.source === 'string') {
        text = dto.source;
        vector = await this.embedder.embed(text);
      } else {
        vector = dto.source;
        text = dto.metadata?.text ?? '';
      }

      const id = dto.id || crypto.randomUUID();
      const acl = await this.getACL(acRequest.candidate, preparedNs);

      const props = {
        content: text,
        metadata: dto.metadata || {},
        smyth_acl: acl ? JSON.stringify(acl) : '',
        smyth_created_at: new Date().toISOString(),
      };

      await this.client.data
        .creator()
        .withClassName(preparedNs)
        .withId(id)
        .withProperties(props)
        .withVector(vector)
        .do();

      insertedIds.push(id);
    }

    return insertedIds;
  }
  protected async delete(
  acRequest: AccessRequest,
  namespace: string,
  deleteTarget: DeleteTarget
): Promise<void> {
  const ac = this.asCandidate(acRequest.candidate);
  const preparedNs = this.constructNsName(ac, namespace);
  if (!(await this.namespaceExists(acRequest, namespace))) return;

  // "all"
  if (deleteTarget === 'all') {
    const res = await this.client.graphql
      .get()
      .withClassName(preparedNs)
      .withFields('_additional { id }')
      .withLimit(10000)
      .do();

    const rows = res?.data?.Get?.[preparedNs] ?? [];
    for (const r of rows) {
      const id = r?._additional?.id;
      if (id) await this.client.data.deleter().withClassName(preparedNs).withId(id).do();
    }
    return;
  }

  // list of ids
  if (Array.isArray(deleteTarget)) {
    for (const id of deleteTarget) {
      await this.client.data.deleter().withClassName(preparedNs).withId(id).do();
    }
    return;
  }

  // single id
  if (typeof deleteTarget === 'string') {
    await this.client.data.deleter().withClassName(preparedNs).withId(deleteTarget).do();
    return;
  }
}
// ============================================================
// Datasource Management (cache-backed, minimal)
// ============================================================

protected async createDatasource(
  acRequest: AccessRequest,
  namespace: string,
  datasource: DatasourceDto
): Promise<IStorageVectorDataSource> {
  const ac = this.asCandidate(acRequest.candidate);
  const preparedNs = this.constructNsName(ac, namespace);
  const key = this.datasourceKey(preparedNs, datasource.id);

  const record: IStorageVectorDataSource = {
    id: datasource.id,
    namespace: preparedNs,
    connector: this.id,
    metadata: datasource.metadata ?? {},
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
  };

  await this.cache.requester(ac).set(key, JSON.stringify(record));
  return record;
}

protected async deleteDatasource(
  acRequest: AccessRequest,
  namespace: string,
  datasourceId: string
): Promise<void> {
  const ac = this.asCandidate(acRequest.candidate);
  const preparedNs = this.constructNsName(ac, namespace);
  const key = this.datasourceKey(preparedNs, datasourceId);

  // CacheConnector may not expose delete → tombstone overwrite is fine
  await this.cache.requester(ac).set(key, '');
}

protected async listDatasources(
  acRequest: AccessRequest,
  namespace: string
): Promise<IStorageVectorDataSource[]> {
  // Minimal impl for now; wire real listing later
  return [];
}
protected async getDatasource(
  acRequest: AccessRequest,
  namespace: string,
  datasourceId: string
): Promise<IStorageVectorDataSource | null> {
  const ac = this.asCandidate(acRequest.candidate);
  const preparedNs = this.constructNsName(ac, namespace);
  const key = this.datasourceKey(preparedNs, datasourceId);

  const raw = await this.cache.requester(ac).get(key); // using cache backend per earlier fix
  if (!raw) return null;

  const parsed =
    typeof raw === 'string'
      ? ((): any => { try { return JSON.parse(raw); } catch { return null; } })()
      : (raw && (raw as any).toString
          ? ((): any => { try { return JSON.parse((raw as any).toString()); } catch { return null; } })()
          : (raw as any));

  if (!parsed) return null;

  return this.coerceDS(parsed, { id: datasourceId, namespace: preparedNs });
}

  // ============================================================
  // Namespace Management
  // ============================================================

  protected async createNamespace(acRequest: AccessRequest, namespace: string): Promise<void> {
    const ac = this.asCandidate(acRequest.candidate);
    const preparedNs = this.constructNsName(ac, namespace);
    if (await this.ensureNamespaceExists(preparedNs)) return;

    await this.client.schema
      .classCreator()
      .withClass({
        class: preparedNs,
        properties: [
          { name: 'content', dataType: ['text'] },
          { name: 'metadata', dataType: ['object'] },
          { name: 'smyth_acl', dataType: ['text'] },
          { name: 'smyth_created_at', dataType: ['date'] },
        ],
        vectorizer: 'none',
      })
      .do();
  }

  protected async deleteNamespace(acRequest: AccessRequest, namespace: string): Promise<void> {
    const ac = this.asCandidate(acRequest.candidate);
    const preparedNs = this.constructNsName(ac, namespace);
    if (!(await this.ensureNamespaceExists(preparedNs))) return;
    await this.client.schema.classDeleter().withClassName(preparedNs).do();
  }

  protected async namespaceExists(acRequest: AccessRequest, namespace: string): Promise<boolean> {
    const preparedNs = this.constructNsName(this.asCandidate(acRequest.candidate), namespace);
    return this.ensureNamespaceExists(preparedNs);
  }
}