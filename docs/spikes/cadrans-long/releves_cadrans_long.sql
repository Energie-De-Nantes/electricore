-- Spike cadrans format long : une ligne par (occurrence de relevé × côté × calendrier × classe).
-- DOMAINE OUVERT : aucun filtre de classe, de calendrier, de classe de mesure ni de sens.
-- Les filtres des flux_* actuels deviennent des colonnes (cote, classe_mesure, sens_mesure,
-- grandeur, iv) que le pivot large ré-applique. cadran_canonique = classe minuscule si elle
-- tombe dans les 7 cadrans (CADRANS), NULL sinon.
-- Lit les vues de staging dbt (schéma flux_enedis) ; hors DAG de prod.

create or replace table {cible} as
with
-- ── R151 ──────────────────────────────────────────────────────────────────────
r151 as (
    select 'R151' as flux, releve_id as occurrence_id, pdl,
           releve ->> '$.Date_Releve' as date_releve, cast(null as varchar) as qualif,
           'distributeur' as cote, releve ->> '$.Id_Calendrier_Distributeur' as id_calendrier,
           c.x as classe, unite, cast(null as varchar) as grandeur, cast(null as varchar) as iv_point
    from flux_enedis.stg_r151, unnest(cast(releve -> '$.Classe_Temporelle_Distributeur' as json[])) c(x)
    union all
    select 'R151', releve_id, pdl, releve ->> '$.Date_Releve', null,
           'fournisseur', releve ->> '$.Id_Calendrier_Fournisseur', c.x, unite, null, null
    from flux_enedis.stg_r151, unnest(cast(releve -> '$.Classe_Temporelle' as json[])) c(x)
),
-- ── R15 ───────────────────────────────────────────────────────────────────────
r15 as (
    select 'R15' as flux, releve_id as occurrence_id, pdl,
           releve ->> '$.Date_Releve' as date_releve, null as qualif,
           'distributeur' as cote, releve ->> '$.Id_Calendrier_Distributeur' as id_calendrier,
           c.x as classe, unite, null as grandeur, null as iv_point
    from flux_enedis.stg_r15, unnest(cast(releve -> '$.Classe_Temporelle_Distributeur' as json[])) c(x)
    union all
    select 'R15', releve_id, pdl, releve ->> '$.Date_Releve', null,
           'fournisseur', releve ->> '$.Id_Calendrier', c.x, unite, null, null
    from flux_enedis.stg_r15, unnest(cast(releve -> '$.Classe_Temporelle' as json[])) c(x)
),
-- ── C15 (avant / après × distributeur / fournisseur) ──────────────────────────
c15_donnees as (
    select prm_id, prm ->> '$.Id_PRM' as pdl, t1.d
    from flux_enedis.stg_c15,
         unnest(cast(prm -> '$.Evenement_Declencheur[0].Releves[0].Donnees_Releve' as json[])) t1(d)
),
c15 as (
    select 'C15' as flux, prm_id as occurrence_id, pdl, d ->> '$.Date_Releve' as date_releve,
           d ->> '$.Code_Qualification' as qualif,
           'distributeur' as cote, d ->> '$.Id_Calendrier_Distributeur' as id_calendrier,
           c.x as classe, null as unite, null as grandeur, null as iv_point
    from c15_donnees, unnest(cast(d -> '$.Classe_Temporelle_Distributeur' as json[])) c(x)
    union all
    select 'C15', prm_id, pdl, d ->> '$.Date_Releve', d ->> '$.Code_Qualification',
           'fournisseur', d ->> '$.Id_Calendrier', c.x, null, null, null
    from c15_donnees, unnest(cast(d -> '$.Classe_Temporelle' as json[])) c(x)
),
-- ── R64 (points d'index journaliers ; occurrence = mesure, date du point) ────
r64_g as (
    select mesure_id, mesure ->> '$.idPrm' as pdl, ctx ->> '$.typeReleve' as type_releve,
           g ->> '$.grandeurMetier' || '/' || (g ->> '$.grandeurPhysique') as grandeur,
           g ->> '$.unite' as unite, g
    from (select mesure_id, mesure, unnest(cast(mesure -> '$.contexte' as json[])) as ctx
          from flux_enedis.stg_r64),
         unnest(cast(ctx -> '$.grandeur' as json[])) t(g)
),
r64_c as (
    select mesure_id, pdl, type_releve, grandeur, unite,
           cal ->> '$.idCalendrier' as id_calendrier,
           lower(cal ->> '$.libelleCalendrier') as libelle_calendrier,
           cl
    from r64_g, unnest(cast(g -> '$.calendrier' as json[])) t(cal),
         unnest(cast(cal -> '$.classeTemporelle' as json[])) t2(cl)
),
r64 as (
    select 'R64' as flux, mesure_id as occurrence_id, pdl, p ->> '$.d' as date_releve,
           type_releve as qualif,
           case when id_calendrier in ('DI000001', 'DI000002', 'DI000003')
                  or libelle_calendrier like '%distributeur%' then 'distributeur' else 'fournisseur' end as cote,
           id_calendrier,
           json_object('Id_Classe_Temporelle', cl ->> '$.idClasseTemporelle', 'Code_Cadran', cl ->> '$.codeCadran',
                       'Valeur', p ->> '$.v') as classe,
           unite, grandeur, p ->> '$.iv' as iv_point
    from r64_c, unnest(cast(cl -> '$.valeur' as json[])) t(p)
),
-- ── R67 (énergies par période ; grille D/F tient lieu de côté) ────────────────
r67_c as (
    select mesure_id, mesure ->> '$.idPrm' as pdl,
           g ->> '$.grandeurMetier' || '/' || (g ->> '$.grandeurPhysique') as grandeur,
           g ->> '$.unite' as unite, cal
    from (select mesure_id, mesure, unnest(cast(mesure -> '$.contexte' as json[])) as ctx
          from flux_enedis.stg_r67),
         unnest(cast(ctx -> '$.grandeur' as json[])) t(g),
         unnest(cast(g -> '$.calendrier' as json[])) t2(cal)
),
r67 as (
    select 'R67' as flux, mesure_id as occurrence_id, pdl,
           (q ->> '$.dbtMesure') || '/' || (q ->> '$.finMesure') as date_releve, null as qualif,
           case when cal ->> '$.codeGrille' = 'D' then 'distributeur' else 'fournisseur' end as cote,
           cal ->> '$.codeCalendrier' as id_calendrier,
           json_object('Id_Classe_Temporelle', cl ->> '$.idClasseTemporelle', 'Valeur', q ->> '$.quantite') as classe,
           unite, grandeur, null as iv_point
    from r67_c, unnest(cast(cal -> '$.classeTemporelle' as json[])) t(cl),
         unnest(cast(cl -> '$.quantite' as json[])) t3(q)
),
tout as (
    select * from r151 union all by name select * from r15 union all by name select * from c15
    union all by name select * from r64 union all by name select * from r67
)
-- Extraction en colonnes nommées (anti-pushdown) puis typage.
select
    flux, occurrence_id, pdl, date_releve, qualif, cote, id_calendrier,
    classe ->> '$.Id_Classe_Temporelle'                       as classe_temporelle,
    classe ->> '$.Code_Cadran'                                as code_cadran,          -- R64 : registre sans classe (IDX_EAS_D1…)
    case when lower(classe ->> '$.Id_Classe_Temporelle') in ({cadrans})
         then lower(classe ->> '$.Id_Classe_Temporelle') end  as cadran_canonique,
    classe ->> '$.Classe_Mesure'                              as classe_mesure,
    classe ->> '$.Sens_Mesure'                                as sens_mesure,
    grandeur, iv_point,
    coalesce(unite, classe ->> '$.Unite_Mesure')              as unite,
    try_cast(classe ->> '$.Valeur' as bigint)                 as valeur
from tout
