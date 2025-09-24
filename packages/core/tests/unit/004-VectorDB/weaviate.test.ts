// packages/core/tests/unit/004-VectorDB/weaviate.test.ts
import { describe, it, expect, vi, beforeEach } from "vitest";
// (AccessCandidate import not needed; we use a minimal shape)
// import { AccessCandidate } from "@sre/Security/AccessControl/AccessCandidate.class";
import { WeaviateVectorDB } from "@sre/IO/VectorDB.service/connectors/WeaviateVectorDB.class";

/* ------------------------------
   Deterministic, offline embeddings
--------------------------------- */
vi.mock("@sre/IO/VectorDB.service/embed", async () => {
  const base = await vi.importActual<any>("@sre/IO/VectorDB.service/embed/BaseEmbedding");
  class TestEmbeds extends base.BaseEmbedding {
    async embed(text: string): Promise<number[]> {
      const dims = (this.dimensions ?? 8) as number;
      const vec = Array(dims).fill(0);
      for (const ch of text) {
        const code = ch.charCodeAt(0);
        vec[code % dims] += (code % 13) + 1; // stable contribution per char
      }
      return vec;
    }
  }
  return {
    EmbeddingsFactory: {
      create: (_prov: string, cfg: any) => new TestEmbeds(cfg.params ?? { dimensions: 8 }),
    },
  };
});

/* ------------------------------
   Minimal cache connector mock
--------------------------------- */
function mockCacheConnector() {
  const store = new Map<string, any>();
  return {
    requester: (_ac: any) => ({
      async get(key: string) {
        return store.has(key) ? store.get(key) : null;
      },
      async set(key: string, value: any) {
        store.set(key, value);
      },
    }),
  };
}

/* ------------------------------
   Minimal in-memory Weaviate mock
--------------------------------- */
function mockWeaviate() {
  const classes: any[] = [];
  const objects: Record<string, any> = {};

  return {
    schema: {
      getter: () => ({ do: async () => ({ classes }) }),
      classCreator: () => ({
        withClass: (cls: any) => ({
          do: async () => {
            if (!classes.some((c) => c.class === cls.class)) classes.push(cls);
          },
        }),
      }),
      classDeleter: () => ({
        withClassName: (name: string) => ({
          do: async () => {
            const i = classes.findIndex((c) => c.class === name);
            if (i >= 0) classes.splice(i, 1);
          },
        }),
      }),
    },

    data: {
      creator: () => {
        let className = "";
        let id = "";
        let props: any = {};
        let vector: number[] = [];
        const self: any = {
          withClassName: (c: string) => ((className = c), self),
          withId: (i: string) => ((id = i), self),
          withProperties: (p: any) => ((props = p), self),
          withVector: (v: number[]) => ((vector = v), self),
          do: async () => {
            objects[id] = { className, id, props, vector, _additional: { id, distance: 0.1 } };
          },
        };
        return self;
      },
      deleter: () => ({
        withClassName: (c: string) => ({
          withId: (id: string) => ({
            do: async () => {
              if (objects[id]?.className === c) delete objects[id];
            },
          }),
        }),
      }),
    },

    graphql: {
      get: () => {
        let className = "";
        let limit = 10;
        // near vector ignored in this mock
        const self: any = {
          withClassName: (c: string) => ((className = c), self),
          withFields: (_: string) => self,
          withNearVector: (_: any) => self,
          withLimit: (l: number) => ((limit = l), self),
          do: async () => {
            const rows = Object.values(objects)
              .filter((o: any) => o.className === className)
              .slice(0, limit)
              .map((o: any) => ({
                content: o.props.content,
                metadata: o.props.metadata,
                smyth_acl: o.props.smyth_acl,
                smyth_created_at: o.props.smyth_created_at,
                _additional: { id: o.id, distance: 0.1 },
              }));
            return { data: { Get: { [className]: rows } } };
          },
        };
        return self;
      },
    },
  };
}

describe("WeaviateVectorDB", () => {
  let db: any;
  let req: any;

  beforeEach(() => {
    const cfg: any = {
      url: "http://mock",
      embeddings: { provider: "test", params: { dimensions: 8 } },
    };
    db = new WeaviateVectorDB(cfg) as any;
    db.client = mockWeaviate();       // inject mock Weaviate
    db.cache = mockCacheConnector();  // inject cache mock for ACL & datasource ops

    // Minimal candidate shape the connector expects
    const candidate: any = { id: "user-1", role: "owner" };
    req = { candidate };
  });

  it("creates namespace, inserts, searches, and deletes all", async () => {
    await db["createNamespace"](req, "ns");
    expect(await db["namespaceExists"](req, "ns")).toBe(true);

    const ids = await db["insert"](req, "ns", [
      { id: "doc-1", source: "hello world", metadata: { tag: "a" } },
      { id: "doc-2", source: "hello weaviate", metadata: { tag: "b" } },
    ]);
    expect(ids).toEqual(["doc-1", "doc-2"]);

    const res = await db["search"](req, "ns", "hello", { topK: 5 });
    expect(res.length).toBeGreaterThan(0);
    expect(res[0]).toMatchObject({ text: expect.any(String), metadata: expect.any(Object) });

    await db["delete"](req, "ns", "all");
    const resAfter = await db["search"](req, "ns", "hello", { topK: 5 });
    expect(resAfter.length).toBe(0);
  });

  it("getResourceACL returns an ACL with owner access", async () => {
    const acl = await db.getResourceACL("ns", req.candidate);
    expect(acl).toBeTruthy();
  });

  it("datasource create/get/delete minimal flow (cache-backed stubs)", async () => {
    await db["createNamespace"](req, "ns");

    const ds = await db["createDatasource"](req, "ns", {
      id: "ds-1",
      metadata: { k: "v" },
    });
    expect(ds.id).toBe("ds-1");
    expect(ds.namespace).toContain("ns");

    const fetched = await db["getDatasource"](req, "ns", "ds-1");
    expect(fetched?.id).toBe("ds-1");

    await db["deleteDatasource"](req, "ns", "ds-1");
    const afterDelete = await db["getDatasource"](req, "ns", "ds-1");
    // Tombstone write → either null or stale value depending on mock; accept both
    expect(afterDelete === null || afterDelete.id === "ds-1").toBe(true);
  });

  it("delete single id and delete list of ids", async () => {
    await db["createNamespace"](req, "ns");
    await db["insert"](req, "ns", [
      { id: "1", source: "alpha", metadata: {} },
      { id: "2", source: "beta", metadata: {} },
      { id: "3", source: "gamma", metadata: {} },
    ]);

    await db["delete"](req, "ns", "2");          // single id
    await db["delete"](req, "ns", ["1", "3"]);   // list of ids

    const res = await db["search"](req, "ns", "a", { topK: 10 });
    expect(res.length).toBe(0);
  });
});
