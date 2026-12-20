-- Linéarisation R64 : une ligne par (relevé, date de relevé), cadrans en colonnes.
--
-- Pivot large de la couche longue `int_r64__index_par_classe` (ADR-0061, #815) : côté
-- distributeur, sur les cadrans (core/models/cadrans.py). Les règles du flux (premier
-- couple CONS/EA, unité, filtre iv, dédoublonnage par livraison la plus récente) sont
-- appliquées par la couche longue, AVANT ce pivot. Une classe sans cadran (ex. HPSEM
-- côté fournisseur) ne tombe dans aucune colonne ; elle reste dans la couche
-- longue (mart `mesures_par_classe`, test warn). HPE / HCE (C1-C4) tombent sur hpb / hcb, P sur pointe.
--
-- Agrégation conditionnelle sur le DOMAINE FERMÉ des cadrans (comme flux_r151) : contrat
-- de colonnes stable quel que soit le corpus, là où un PIVOT ne crée que les cadrans
-- rencontrés → binder error en aval sur les absents (ex. modèle `releves`).
with cadrans as (
    select
        releve_id,
        occurrence_id,
        pdl,
        etape_metier,
        contexte_releve,
        type_releve,
        unite,
        date_releve,
        -- Calendrier distributeur conservé (#304). Un relevé n'a qu'un calendrier
        -- distributeur actif → max() est déterministe.
        max(id_calendrier)                            as id_calendrier_distributeur,
        {{ pivot_cadrans() }}
    from {{ ref('int_r64__index_par_classe') }}
    where cote = 'distributeur'
    group by all
),

en_tete as (
    select distinct mesure_id as occurrence_id, id_demande, si_demandeur, code_flux, format
    from {{ ref('stg_r64') }}
)

-- Identité (ADR-0028, #232) : releve_id = CLÉ MÉTIER déterministe avec discriminant
-- type_releve (R64 distingue ses relevés par type, pas par avant/après), mintée par la
-- couche longue. R64 n'a pas d'Id_Releve natif → id_releve NULL ; nature canonique
-- dérivée d'etapeMetier (BRUT/VALID→réel, CORR→corrigé). occurrence_id = mesure_id de la
-- livraison gagnante (provenance forensique). date_releve est un INSTANT (TIMESTAMPTZ)
-- ancré Paris par la couche longue (ADR-0042) ; index en kWh entiers (ADR-0034).
select
    releve_id,
    cast(null as varchar)   as id_releve,
    {{ nature_depuis_etape_metier("etape_metier") }} as nature_index,
    pdl,
    etape_metier,
    contexte_releve,
    type_releve,
    'EA'                    as grandeur_physique,
    'CONS'                  as grandeur_metier,
    unite,
    en_tete.id_demande,
    en_tete.si_demandeur,
    en_tete.code_flux,
    en_tete.format,
    occurrence_id,
    -- Source résiduelle descendue du loader (ADR-0042, #394) : `r64()` devient un SELECT *.
    'flux_R64' as source,
    cadrans.* exclude (releve_id, occurrence_id, pdl, etape_metier, contexte_releve, type_releve, unite)
from cadrans
join en_tete using (occurrence_id)
