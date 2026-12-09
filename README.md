# 🌍 World Population — Pipeline de Dados no Microsoft Fabric

Projeto de engenharia e análise de dados sobre a **população mundial**, construído no **Microsoft Fabric** com arquitetura medalhão (**Bronze → Silver → Gold**) e um **dashboard no Power BI**. Todo o workspace está versionado neste repositório pela integração Git do Fabric.

---

## 🏗️ Arquitetura

```mermaid
flowchart LR
    A[world_population.csv] --> B[(lh_bronze<br/>dados brutos)]
    B -->|nb_bronze_to_silver| C[(lh_silver<br/>tb_world_population)]
    C -->|nb_silver_to_gold| D[(lh_gold<br/>modelo estrela)]
    D --> E[Dashboard_world_population<br/>Semantic Model]
    E --> F[📊 Dashboard Power BI]
```

| Camada | Lakehouse | O que contém |
|---|---|---|
| 🥉 **Bronze** | `lh_bronze` | CSV original (`world_population.csv`, separador `;`), sem tratamento |
| 🥈 **Silver** | `lh_silver` | Tabela Delta `tb_world_population`, limpa, tipada e validada |
| 🥇 **Gold** | `lh_gold` | Modelo dimensional (dimensões + fatos) pronto para o Power BI |

---

## 🔄 Transformações

### Bronze → Silver (`nb_bronze_to_silver`)
- Padronização dos nomes de colunas para *snake_case* em português (`pais`, `continente`, `populacao_2022`, `area_km2`…)
- Conversão de tipos (população e área para `Long`; densidade, taxa de crescimento e % mundial para `Double`, trocando vírgula decimal por ponto)
- **Correções de qualidade:**
  - `taxa_crescimento` vinha multiplicada por 10 em 171 países → valores corrigidos
  - `densidade_km2` tinha nulos e valores x10 → recalculada como `populacao_2022 / area_km2`
- Limpeza: remoção de espaços, descarte de registros sem `cca3` e de duplicados
- Coluna de auditoria `data_carga`
- Gravação em Delta: `lh_silver.dbo.tb_world_population`

### Silver → Gold (`nb_silver_to_gold`)
Modelo estrela:

| Tabela | Tipo | Descrição |
|---|---|---|
| `dim_continente` | Dimensão | Continentes com chave substituta `sk_continente` |
| `dim_pais` | Dimensão | País, código `cca3`, capital, continente e área |
| `dim_ano` | Dimensão | Anos disponíveis (1970 a 2022) |
| `fato_populacao` | Fato | População por país e ano (*unpivot* das colunas `populacao_AAAA`) |
| `fato_indicadores_2022` | Fato | Ranking, densidade, taxa de crescimento e % da população mundial em 2022 |

---

## ✅ Validações de qualidade

Os notebooks interrompem a execução (`assert`) se algo estiver errado:
- Nenhum `cca3` duplicado
- População 2022 sempre maior que zero
- `taxa_crescimento` dentro da faixa esperada (0,8 a 1,2)
- Nenhuma densidade nula
- A população total de 2022 na **Gold** é igual à da **Silver**
- `dim_pais` contém todos os países da Silver

Também há um relatório automático de qualidade dos dados da camada Bronze (`lh_bronze_DataQuality`).

---

## 📊 Dashboard

Os relatórios **Dashboard População Mundial** e **Dashboard_world_population** usam o modelo semântico `Dashboard_world_population`, construído sobre a camada Gold.

---

## 📁 Estrutura do repositório

```
├── lh_bronze.Lakehouse/                     # Lakehouse Bronze (dados brutos)
├── lh_silver.Lakehouse/                     # Lakehouse Silver (dados tratados)
├── lh_gold.Lakehouse/                       # Lakehouse Gold (modelo estrela)
├── nb_bronze_to_silver.Notebook/            # ETL Bronze → Silver (PySpark)
├── nb_silver_to_gold.Notebook/              # ETL Silver → Gold (PySpark)
├── Dashboard_world_population.SemanticModel/
├── Dashboard_world_population.Report/
├── Dashboard População Mundial.Report/
├── lh_bronze_DataQuality (automatically generated).*
└── README.md
```

---

## 🛠️ Tecnologias

- Microsoft Fabric (Lakehouse, Notebooks, integração com Git)
- PySpark / Spark SQL e Delta Lake
- Power BI (modelo semântico e relatórios)

---

## ▶️ Como reproduzir

1. Crie um workspace no Microsoft Fabric e conecte-o a este repositório (**Workspace settings → Git integration**).
2. Envie o arquivo `world_population.csv` para `Files/` do `lh_bronze` (ajuste o caminho no notebook, se necessário).
3. Execute `nb_bronze_to_silver` e depois `nb_silver_to_gold`.
4. Atualize o modelo semântico e abra o dashboard.

---

## 📌 Projeto anterior

Este repositório começou com uma análise do **World Happiness Report** feita em tabela dinâmica no Excel. Os arquivos dessa versão (`world-happiness-report.csv` e as imagens `World_Happiness_2021-*.png`) continuam no repositório como histórico.

---

👩‍💻 Desenvolvido por [Viviane Silper](https://github.com/vivianesilper)
