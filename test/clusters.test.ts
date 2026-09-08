import { describe, expect, it } from 'vitest';
import { parseClusters, selectOnlineClusters } from '../src/config.js';

describe('多 cluster 凭证解析', () => {
  it('CLUSTERS JSON 数组优先（10 个 cluster 的写法）', () => {
    const cs = parseClusters({
      CLUSTERS: JSON.stringify([
        { id: 'aaa111', secret: 's1' },
        { id: 'bbb222', secret: 's2' },
      ]),
      CLUSTER_ID: 'ignored',
      CLUSTER_SECRET: 'ignored',
    });
    expect(cs).toEqual([
      { id: 'aaa111', secret: 's1' },
      { id: 'bbb222', secret: 's2' },
    ]);
  });

  it('传统单组保持兼容', () => {
    expect(parseClusters({ CLUSTER_ID: 'only', CLUSTER_SECRET: 's' })).toEqual([{ id: 'only', secret: 's' }]);
  });

  it('编号扩展：CLUSTER_ID_2/3… 往后接', () => {
    const cs = parseClusters({
      CLUSTER_ID: 'c1',
      CLUSTER_SECRET: 's1',
      CLUSTER_ID_2: 'c2',
      CLUSTER_SECRET_2: 's2',
      CLUSTER_ID_3: 'c3',
      CLUSTER_SECRET_3: 's3',
    });
    expect(cs.map((c) => c.id)).toEqual(['c1', 'c2', 'c3']);
  });

  it('编号必须连续：缺了 _2，后面的 _3 不会被吞掉而是单独报错', () => {
    // _2 缺 secret -> 成对校验先炸，而不是静默跳过
    expect(() => parseClusters({ CLUSTER_ID: 'c1', CLUSTER_SECRET: 's1', CLUSTER_ID_2: 'c2' })).toThrow(/成对/);
  });

  it('CLUSTERS 非法 JSON / 空数组 / 缺字段都报错', () => {
    expect(() => parseClusters({ CLUSTERS: 'not-json' })).toThrow(/JSON/);
    expect(() => parseClusters({ CLUSTERS: '[]' })).toThrow(/至少/);
    expect(() => parseClusters({ CLUSTERS: '[{"id":"x"}]' })).toThrow(/secret/);
  });

  it('id 重复（复制粘贴手误）直接拦掉', () => {
    expect(() => parseClusters({ CLUSTER_ID: 'dup', CLUSTER_SECRET: 's1', CLUSTER_ID_2: 'dup', CLUSTER_SECRET_2: 's2' })).toThrow(
      /重复/,
    );
  });

  it('一个身份都没有时报错', () => {
    expect(() => parseClusters({})).toThrow(/CLUSTER_ID/);
  });
});

describe('选择性上线：随机抽 N 个', () => {
  const ten = Array.from({ length: 10 }, (_, i) => ({ id: `c${i}`, secret: `s${i}` }));

  it('不填数量 = 全上（返回拷贝，原数组不动）', () => {
    const got = selectOnlineClusters(ten, undefined);
    expect(got).toHaveLength(10);
    expect(got).not.toBe(ten);
  });

  it('数量 >= 总数 = 全上', () => {
    expect(selectOnlineClusters(ten, 10)).toHaveLength(10);
    expect(selectOnlineClusters(ten, 99)).toHaveLength(10);
  });

  it('抽 3 个：数量对、无重复、都是原身份', () => {
    const got = selectOnlineClusters(ten, 3);
    expect(got).toHaveLength(3);
    expect(new Set(got.map((c) => c.id)).size).toBe(3);
    for (const c of got) expect(ten).toContainEqual(c);
  });

  it('可注入 rand：固定种子结果确定', () => {
    const zero = () => 0;
    expect(selectOnlineClusters(ten, 3, zero).map((c) => c.id)).toEqual(['c0', 'c1', 'c2']);
    const one = () => 0.999999;
    expect(selectOnlineClusters(ten, 3, one).map((c) => c.id)).toEqual(['c9', 'c0', 'c1']);
  });

  it('多次随机抽的分布是散的（10 次里至少出现 5 个不同身份）', () => {
    const seen = new Set<string>();
    for (let i = 0; i < 10; i++) {
      for (const c of selectOnlineClusters(ten, 3)) seen.add(c.id);
    }
    expect(seen.size).toBeGreaterThanOrEqual(5);
  });
});
