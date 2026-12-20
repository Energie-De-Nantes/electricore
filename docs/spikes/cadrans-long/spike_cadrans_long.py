"""Spike « cadrans en format long » — inventaire des classes temporelles, équivalence
long → large, coût de stockage.

Repro (base d'ingestion où `dbt run` des flux_* a déjà tourné avec le code de main) :

    .venv/bin/python docs/spikes/cadrans-long/spike_cadrans_long.py <base.duckdb> [dossier_travail]

La base source est ouverte en LECTURE SEULE. La table longue est construite dans une base
de travail séparée (`<dossier_travail>/spike_long.duckdb`, défaut : $TMPDIR/spike-cadrans),
avec les bases de mesure de taille. Le SQL de la table longue est dans
`releves_cadrans_long.sql` (même dossier) : hors DAG dbt, rien ne change au build normal.

RGPD : le script n'imprime que des agrégats (comptes, codes de calendrier et de classe,
dates). Aucun PDL, RSC, numéro d'affaire n'est imprimé.
"""

import os
import sys
import tempfile
import time
from pathlib import Path

import duckdb

from electricore.core.models.cadrans import CADRANS

ICI = Path(__file__).parent
SRC = sys.argv[1] if len(sys.argv) > 1 else "electricore/ingestion/flux_enedis_pipeline.duckdb"
TRAVAIL = Path(sys.argv[2] if len(sys.argv) > 2 else Path(tempfile.gettempdir()) / "spike-cadrans")
TRAVAIL.mkdir(parents=True, exist_ok=True)
LONG_DB = TRAVAIL / "spike_long.duckdb"

LISTE_CADRANS = ", ".join(f"'{c}'" for c in CADRANS)


def pivot(valeur: str = "valeur", cond: str = "", alias: str = "") -> str:
    """Miroir de la macro dbt `pivot_cadrans`, appliqué à la colonne `cadran_canonique`."""
    return ",\n".join(
        f"max(case when {cond}cadran_canonique = '{c}' then {valeur} end) as {alias}index_{c}_kwh" for c in CADRANS
    )


def cols(prefixe: str = "") -> str:
    return ", ".join(f"{prefixe}index_{c}_kwh" for c in CADRANS)


def titre(t: str) -> None:
    print(f"\n## {t}\n")


con = duckdb.connect()
con.execute("set threads=1; set preserve_insertion_order=false")
con.execute(f"attach '{SRC}' as flux_enedis_pipeline (read_only)")
con.execute("use flux_enedis_pipeline")
LONG_DB.unlink(missing_ok=True)
con.execute(f"attach '{LONG_DB}' as spike")

# ── 0. Construction de la table longue ─────────────────────────────────────────
sql_long = (ICI / "releves_cadrans_long.sql").read_text()
sql_long = sql_long.replace("{cible}", "spike.main.releves_cadrans_long").replace("{cadrans}", LISTE_CADRANS)
t0 = time.time()
con.execute(sql_long)
duree_long = time.time() - t0
L = "spike.main.releves_cadrans_long"

# Filtres de linéarisation des flux_* actuels, HORS domaine des cadrans : ce que la table
# longue conserve et que le pivot large ré-applique.
con.execute(f"""
create temp view l as select *,
  case flux
    when 'R151' then cote = 'distributeur'
    when 'R15'  then cote = 'distributeur' and classe_mesure = '1' and sens_mesure = '0'
    when 'C15'  then cote = 'distributeur' and qualif in ('1', '2') and classe_mesure = '1' and sens_mesure = '0'
    when 'R64'  then cote = 'distributeur' and grandeur = 'CONS/EA' and classe_temporelle is not null
                     and iv_point = '0' and date_releve is not null and valeur is not null
    when 'R67'  then grandeur = 'CONS/EA' and classe_temporelle is not null
  end is true as filtres_ok
from {L}
""")

titre("0. Table longue")
print(f"construite en {duree_long:.1f} s (1 thread)")
con.sql("select flux, cote, count(*) as lignes from l group by all order by all").show()

# ── 1. Inventaire ─────────────────────────────────────────────────────────────
titre("1a. Côté distributeur : (calendrier, classe) × filtres × domaine des 7 cadrans")
con.sql("""
select flux, coalesce(id_calendrier, '∅') as calendrier, coalesce(classe_temporelle, '∅') as classe,
       coalesce(grandeur, classe_mesure || '/' || sens_mesure, '') as mesure,
       case when iv_point is null and flux = 'R64' then 'iv∅' else coalesce(iv_point, '') end as iv,
       cadran_canonique is not null as canon, filtres_ok,
       count(*) as valeurs, count(distinct occurrence_id || coalesce(date_releve, '')) as releves,
       count(distinct pdl) as pdl
from l where cote = 'distributeur'
  and (flux not in ('R64', 'R67') or grandeur in ('CONS/EA'))
group by all order by all
""").show(max_rows=500, max_width=250)

titre("1b. Côté fournisseur : classes (calendriers regroupés par préfixe)")
con.sql("""
select flux, left(coalesce(id_calendrier, '∅'), 2) as prefixe_cal, count(distinct id_calendrier) as nb_cal,
       coalesce(classe_temporelle, '∅') as classe, cadran_canonique is not null as canon,
       count(*) as valeurs, count(distinct pdl) as pdl
from l where cote = 'fournisseur' and (grandeur is null or grandeur = 'CONS/EA')
  and (classe_mesure is null or (classe_mesure = '1' and sens_mesure = '0'))
group by all order by flux, prefixe_cal, valeurs desc
""").show(max_rows=500, max_width=250)

titre("1c. Perte due au DOMAINE FERMÉ (filtres actuels OK, classe hors des 7 cadrans)")
con.sql("""
with r as (
  select flux, occurrence_id || coalesce(date_releve, '') as rel, pdl,
         cadran_canonique is not null as canon
  from l where filtres_ok
), par_rel as (
  select flux, rel, any_value(pdl) pdl, bool_or(canon) garde_un, bool_and(canon) tout_garde,
         count(*) n, count(*) filter (not canon) n_jete
  from r group by all
)
select flux, sum(n) as valeurs_filtrees, sum(n_jete) as valeurs_jetees,
  round(100.0 * sum(n_jete) / sum(n), 3) as pct_valeurs,
  count(*) as releves, count(*) filter (not tout_garde) as releves_amputes,
  count(*) filter (not garde_un) as releves_vides,
  count(distinct pdl) as pdl, count(distinct pdl) filter (not tout_garde) as pdl_touches
from par_rel p group by flux order by flux
""").show()

titre("1d. Pertes R64/R67 qui ne viennent PAS du domaine fermé (côté distributeur, CONS/EA)")
con.sql("""
select flux, coalesce(id_calendrier, '∅') as calendrier,
  case when classe_temporelle is null then 'classe ∅ (codeCadran)'
       when iv_point is null and flux = 'R64' then 'iv ∅' else 'autre' end as motif,
  count(*) as valeurs, count(distinct occurrence_id || date_releve) as releves, count(distinct pdl) as pdl,
  min(left(date_releve, 10)) as premier, max(left(date_releve, 10)) as dernier
from l where flux in ('R64', 'R67') and cote = 'distributeur' and grandeur = 'CONS/EA' and not filtres_ok
group by all order by all
""").show(max_width=250)

titre("1e. R64 calendrier 'D' : contexte des relevés")
con.sql("""
select qualif as type_releve, case when classe_temporelle is null then 'codeCadran' else 'classe' end forme,
  count(distinct occurrence_id || date_releve) releves, count(distinct pdl) pdl,
  min(left(date_releve, 10)) premier, max(left(date_releve, 10)) dernier
from l where flux = 'R64' and id_calendrier = 'D' and grandeur = 'CONS/EA' group by all order by all
""").show()

titre("1f. Poids des classes hors domaine dans l'index distributeur (somme des index par relevé)")
# Index cumulés : on rapporte, par relevé, la part de la somme des index portée par les
# classes hors domaine, puis on agrège (médiane / min / max) — sans filtre iv pour R64.
con.sql("""
with r as (
  select flux, occurrence_id || coalesce(date_releve, '') rel,
         sum(valeur) filter (cadran_canonique is null) hors, sum(valeur) tot
  from l
  where cote = 'distributeur' and classe_temporelle is not null and valeur is not null
    and (grandeur is null or grandeur = 'CONS/EA') and (classe_mesure is null or (classe_mesure = '1' and sens_mesure = '0'))
  group by all having count(*) filter (cadran_canonique is null) > 0 and tot > 0
)
select flux, count(*) releves, round(median(hors / tot), 3) part_mediane,
       round(min(hors / tot), 3) part_min, round(max(hors / tot), 3) part_max
from r group by flux order by flux
""").show()

titre("1g. R64 AS : registres codeCadran IDX_EAS_D* ↔ classes DI000003 (même PDL, même instant, même valeur)")
con.sql("""
with a as (select pdl, date_releve, code_cadran, valeur from l
           where flux = 'R64' and code_cadran like 'IDX_EAS_D%' and grandeur = 'CONS/EA'),
     d as (select distinct pdl, date_releve, classe_temporelle, valeur from l
           where flux = 'R64' and id_calendrier like 'DI%' and grandeur = 'CONS/EA' and valeur > 0)
select a.code_cadran, d.classe_temporelle, count(*) as correspondances
from a join d using (pdl, date_releve, valeur) group by all order by all
""").show()

# ── 2. Équivalence long → large ───────────────────────────────────────────────
titre("2. Équivalence : pivot de la table longue vs colonnes index_*_kwh de flux_*")
NON_NULS = lambda p="": f"coalesce({cols(p)}) is not null"  # noqa: E731

requetes = {
    "R151": (
        f"""select occurrence_id, {pivot("case when unite = 'Wh' then valeur // 1000 else valeur end")}
            from l where flux = 'R151' and filtres_ok and cadran_canonique is not null group by 1""",
        f"select occurrence_id, {cols()} from flux_enedis.flux_r151 where {NON_NULS()}",
    ),
    "R15": (
        f"""select occurrence_id, {pivot()}
            from l where flux = 'R15' and filtres_ok and cadran_canonique is not null group by 1""",
        f"select occurrence_id, {cols()} from flux_enedis.flux_r15 where {NON_NULS()}",
    ),
    "C15": (
        f"""with piv as (
              select occurrence_id as prm_id,
                {pivot(cond="qualif = '1' and ", alias="avant_")},
                {pivot(cond="qualif = '2' and ", alias="apres_")}
              from l where flux = 'C15' and filtres_ok group by 1
            ), flat as (
              select prm_id, file_name, modification_date, prm ->> '$.Id_PRM' as pdl,
                prm ->> '$.Situation_Contractuelle[0].Ref_Situation_Contractuelle' as rsc,
                cast(prm ->> '$.Evenement_Declencheur[0].Date_Evenement' as timestamptz) as date_evenement,
                prm ->> '$.Evenement_Declencheur[0].Nature_Evenement' as evt
              from flux_enedis.stg_c15
            ), d as (
              select * from flat left join piv using (prm_id)
              qualify row_number() over (partition by pdl, rsc, date_evenement, evt
                                         order by modification_date asc, file_name asc) = 1
            )
            select pdl, rsc, date_evenement, evt, {cols("avant_")}, {cols("apres_")} from d
            where {NON_NULS("avant_")} or {NON_NULS("apres_")}""",
        f"""select pdl, ref_situation_contractuelle, date_evenement, evenement_declencheur,
              {cols("avant_")}, {cols("apres_")} from flux_enedis.flux_c15
            where {NON_NULS("avant_")} or {NON_NULS("apres_")}""",
    ),
    # R64 : le dédoublonnage des livraisons (qualify) tourne sur TOUTES les lignes
    # (mesure, date) ayant au moins un point valide, y compris hors domaine — reproduit tel quel.
    "R64": (
        f"""with ctxs as (
              select mesure_id, mesure ->> '$.idPrm' as pdl,
                     generate_subscripts(cs, 1) as ctx_i, unnest(cs) as ctx
              from (select mesure_id, mesure, cast(mesure -> '$.contexte' as json[]) cs from flux_enedis.stg_r64)
            ), gs as (
              select mesure_id, pdl, ctx_i, ctx, generate_subscripts(gg, 1) as g_i, unnest(gg) as g
              from (select *, cast(ctx -> '$.grandeur' as json[]) gg from ctxs)
            ), gx as (
              select mesure_id, pdl, ctx_i, g_i, ctx ->> '$.typeReleve' as type_releve,
                     g ->> '$.grandeurMetier' as gm, g ->> '$.grandeurPhysique' as gp, g ->> '$.unite' as unite
              from gs
            ), meta as (
              select * from (select *, row_number() over (partition by mesure_id order by ctx_i, g_i) as rang
                             from gx where gm = 'CONS' and gp = 'EA') where rang = 1
            ), en_tete as (
              select distinct mesure_id, modification_date from flux_enedis.stg_r64
            ), piv as (
              select occurrence_id as mesure_id, cast(date_releve as timestamp) as d, {pivot()}
              from l where flux = 'R64' and filtres_ok group by 1, 2
            )
            select meta.pdl, meta.type_releve, timezone('Europe/Paris', d) as date_releve,
              {", ".join(f"case when meta.unite = 'Wh' then index_{c}_kwh // 1000 else index_{c}_kwh end" for c in CADRANS)}
            from piv join meta using (mesure_id) join en_tete using (mesure_id)
            qualify row_number() over (partition by meta.pdl, meta.type_releve, d
                                       order by en_tete.modification_date desc, mesure_id desc) = 1
                and {NON_NULS()}""",
        f"select pdl, type_releve, date_releve, {cols()} from flux_enedis.flux_r64 where {NON_NULS()}",
    ),
}

for flux, (q_long, q_large) in requetes.items():
    t0 = time.time()
    con.execute(f"create or replace temp table eq_long as {q_long}")
    con.execute(f"create or replace temp table eq_large as {q_large}")
    n_long, n_large = (con.sql(f"select count(*) from {t}").fetchone()[0] for t in ("eq_long", "eq_large"))
    a = con.sql("select count(*) from (select * from eq_long except all select * from eq_large)").fetchone()[0]
    b = con.sql("select count(*) from (select * from eq_large except all select * from eq_long)").fetchone()[0]
    print(
        f"{flux:5} lignes long→large={n_long:>8}  flux_*={n_large:>8}  long∖large={a}  large∖long={b}"
        f"  ({time.time() - t0:.1f} s)"
    )

# Relevés que le large garde ENTIÈREMENT vides (aucun cadran canonique) : invisibles en aval.
titre("2b. Lignes flux_* à index entièrement NULL (relevé vidé au pivot)")
for flux, table, cond in [
    ("R151", "flux_r151", NON_NULS()),
    ("R15", "flux_r15", NON_NULS()),
    ("C15", "flux_c15", f"{NON_NULS('avant_')} or {NON_NULS('apres_')}"),
    ("R64", "flux_r64", NON_NULS()),
]:
    n, v = con.sql(f"select count(*), count(*) filter (not ({cond})) from flux_enedis.{table}").fetchone()
    print(f"{flux:5} {table:10} lignes={n:>8}  index tous NULL={v}")

# ── 3. Coût ───────────────────────────────────────────────────────────────────
titre("3. Coût de stockage (bases DuckDB isolées, après checkpoint)")


def taille(nom: str, requete: str) -> tuple[int, int]:
    chemin = TRAVAIL / f"taille_{nom}.duckdb"
    chemin.unlink(missing_ok=True)
    con.execute(f"attach '{chemin}' as t_{nom}")
    con.execute(f"create table t_{nom}.main.t as {requete}")
    n = con.sql(f"select count(*) from t_{nom}.main.t").fetchone()[0]
    con.execute(f"checkpoint t_{nom}")
    con.execute(f"detach t_{nom}")
    vide = TRAVAIL / "taille_vide.duckdb"
    vide.unlink(missing_ok=True)
    duckdb.connect(str(vide)).close()
    return n, chemin.stat().st_size - vide.stat().st_size


variantes = {
    # Les 7 colonnes larges actuelles + la clé releve_id, toutes sources index confondues.
    "large_7_cadrans": f"""
        select releve_id, {cols()} from flux_enedis.flux_r151 union all
        select releve_id, {cols()} from flux_enedis.flux_r15 union all
        select releve_id, {cols()} from flux_enedis.flux_r64""",
    # Coût d'élargir le domaine en LARGE : +9 colonnes quasi vides (p, hpe, hce, thn…).
    "large_16_cadrans_creux": f"""
        select *, {", ".join(f"cast(null as bigint) as index_x{i}_kwh" for i in range(9))} from (
        select releve_id, {cols()} from flux_enedis.flux_r151 union all
        select releve_id, {cols()} from flux_enedis.flux_r15 union all
        select releve_id, {cols()} from flux_enedis.flux_r64)""",
    # Même contenu en long étroit (releve_id, cadran, valeur) — lignes non nulles seulement.
    "long_etroit_7_cadrans": f"""
        unpivot (select releve_id, {cols()} from flux_enedis.flux_r151 union all
                 select releve_id, {cols()} from flux_enedis.flux_r15 union all
                 select releve_id, {cols()} from flux_enedis.flux_r64)
        on {cols()} into name cadran value valeur""",
    # Table longue COMPLÈTE (tous côtés, toutes grandeurs, toutes classes, 5 flux).
    "long_complet": f"select * from {L}",
    # Table longue réduite à ce qu'un modèle de relevés retiendrait (filtres OK, domaine ouvert).
    "long_filtre_domaine_ouvert": """
        select flux, occurrence_id, date_releve, qualif, id_calendrier, classe_temporelle,
               cadran_canonique, valeur from l where filtres_ok""",
}
for nom, q in variantes.items():
    n, octets = taille(nom, q)
    print(f"{nom:28} lignes={n:>9}  disque≈{octets / 1e6:6.1f} Mo")
print(f"base source entière : {os.path.getsize(SRC) / 1e6:.0f} Mo")
