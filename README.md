# 全球科学家人才迁徙

用 OpenAlex 作者档案里的机构年份，还原作者在哪些年出现在哪个国家，再据此统计跨国流动。国家来自论文上的机构地址。同一年出现在多个国家时，这一年不计入定向迁徙。

数据来自 2026-10-14 的 OpenAlex authors Parquet 快照，共 101,066,311 条作者记录。其中 47,376,356 名作者至少有一条带国家和机构的 1800–2026 年任职记录。原始快照和全表在 `E:\talent-migration-data`。作者的论文数、被引次数、学科和 ORCID 也取自这份快照。

任职年份只保留 1800 到 2026。迁徙按相邻两个“单一年份、单一国家”的观察年计算：国家变了记为跨国流动，国家不变但唯一机构变了记为同国换机构。中间没有论文的年份不补。某年只有一个国家、但有多家机构时，流动记录里的机构留空。

## 结果

| 指标 | 数量 |
| --- | --- |
| 有机构国家的作者 | 47,376,356 |
| 至少一次跨国流动的作者 | 3,315,967 |
| 跨国流动次数 | 5,241,880 |
| 其中回到以前待过的国家 | 2,253,383 |
| 同国换机构次数 | 7,943,020 |
| 有 ORCID 的作者 | 10,294,540 |
| 有学科的作者 | 47,270,036 |

## 跨国流动表

`country_moves.parquet` 一行是一次跨国流动。

| 字段 | 含义 |
| --- | --- |
| `author_id` / `display_name` / `orcid` | 作者编号、姓名、ORCID |
| `from_year` / `to_year` / `gap_years` | 离开年、到达年、两次观察间隔 |
| `academic_age` | 到达年减去学术起始年 |
| `from_country` / `to_country` | 出发国、到达国 |
| `is_return` | 到达国是否在到达年之前出现过 |
| `from_institution` / `to_institution` | 离开和到达时的机构 |
| `from_institution_type` / `to_institution_type` | 机构类型，例如 `education`、`company`、`healthcare` |
| `from_ror` / `to_ror` | 机构 ROR |
| `works_count` / `cited_by_count` / `h_index` | 作者在快照中的论文数、被引次数、h 指数 |
| `top_topic` / `top_subfield` / `top_field` / `top_domain` | 作者最主要的主题、子领域、领域、学科 |

`academic_age` 的起始年优先用快照里最早有论文的年份，没有则用最早任职年。

## 其他全表

| 文件 | 内容 |
| --- | --- |
| `authors.parquet` | 作者汇总，并补上 ORCID、论文数、被引、h 指数、学科 |
| `institution_moves.parquet` | 同国换机构记录，字段与跨国流动表对应 |
| `author_stays.parquet` | 逐年任职明细，含机构类型 |
| `author_year.parquet` | 每位作者每年的国家数、机构数；仅一国一机构时给出国家和机构 |
| `institutions.parquet` | 机构编号、名称、国家、ROR、类型 |
| `country_flows.csv` | 按出发国、到达国、到达年汇总，并给出回流次数和学术年龄中位数 |
| `country_field_flows.csv` | 在国家流向之上再按作者主要领域和学科拆分 |
| `institution_flows.parquet` | 机构到机构的跨国流向 |
| `country_stock.csv` | 各国历年作者存量 |

仓库里的 `data/` 放汇总表和抽样：国家流向、各国存量、分学科流向、机构表、机构流向，以及跨国次数最多的 10 万名作者和 2 万条流动样例。

作者全表、流动全表和逐年任职明细在 [v1.0.0](https://github.com/xiaoyangyyy/talent-migration/releases/tag/v1.0.0)：

| 文件 | 内容 |
| --- | --- |
| `authors.parquet` | 作者全表 |
| `country_moves.parquet` | 跨国流动全表 |
| `institution_moves.parquet` | 同国换机构全表 |
| `author_stays_part01.parquet` … `author_stays_part04.parquet` | 逐年任职明细，四卷合在一起是全表 |

四卷任职明细可以一起读：`read_parquet('author_stays_part*.parquet')`。

间隔很长的流动，常见于同名作者被合并，或早期年份本身不可靠。`gap_years` 可用来筛选。

## 复现

```
python download.py
python build.py
python enrich.py
```

下载会按文件大小续传。构建会跳过已经写好的任职切片。补充字段会跳过已经写好的作者和机构切片。若任职表是在加入年份过滤之前生成的，再运行 `python repair_years.py`。
