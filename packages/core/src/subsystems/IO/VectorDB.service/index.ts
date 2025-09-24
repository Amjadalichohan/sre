//==[ SRE: Storage ]======================

import { ConnectorService, ConnectorServiceProvider } from '@sre/Core/ConnectorsService';
import { TConnectorService } from '@sre/types/SRE.types';

import { PineconeVectorDB } from './connectors/PineconeVectorDB.class';
import { RAMVectorDB } from './connectors/RAMVectorDB.class';      // ← fix typo (was RAMVecrtorDB)
import { MilvusVectorDB } from './connectors/MilvusVectorDB.class';
import { WeaviateVectorDB } from './connectors/WeaviateVectorDB.class'; // ← add Weaviate

export class VectorDBService extends ConnectorServiceProvider {
  public register() {
    ConnectorService.register(TConnectorService.VectorDB, 'Pinecone',  PineconeVectorDB);
    ConnectorService.register(TConnectorService.VectorDB, 'RAMVec',    RAMVectorDB);
    ConnectorService.register(TConnectorService.VectorDB, 'Milvus',    MilvusVectorDB);
    ConnectorService.register(TConnectorService.VectorDB, 'Weaviate',  WeaviateVectorDB); // ← register
  }
}
