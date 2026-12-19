-- Linéarisation F12 : une ligne par Element_Valorise (détail valorisé distributeur).
--
-- Éclatement Sous_Lot → Element_Valorise. Les champs du Sous_Lot parent (PDL, tarif,
-- puissance pondérée…) sont en scope après unnest. Chaque Element_Valorise porte UNE
-- seule des quatre classes (choice XSD, GUI.0124 § 5.2.2.6) : Acheminement, Prestations,
-- Option, Frais_Divers — toutes ont Quantite / Unite_Quantite / Prix_Unitaire / Montant_HT,
-- lus par coalesce sur la classe présente (`classe_ev`, #759). Dates propres aux classes :
-- Prestations = date_effet / date_envoi / num_dossier (affaire SGE), pas de période ;
-- Option = date_souscription en plus de date_debut / date_fin.
-- Signe : montant_ht et prix_unitaire sont DÉJÀ signés dans le flux (crédit Z → négatif,
-- somme des montants = Sous_Total) ; ne pas réappliquer code_debit_credit.
-- taux_tva reste VARCHAR (« 20.000 », code) ; les quantités/prix/montants sont typés.

with sl as (
    select flux, num_facture, date_facture, s.v as sl
    from {{ ref('stg_f12') }},
        unnest(cast(content -> '$.Sous_Lot' as json[])) as s(v)
),

ev as (
    select flux, num_facture, date_facture, sl, e.v as ev
    from sl,
        unnest(cast(sl -> '$.Element_Valorise' as json[])) as e(v)
),

cl as (
    select
        *,
        case
            when (ev -> '$.Acheminement') is not null then 'Acheminement'
            when (ev -> '$.Prestations') is not null then 'Prestations'
            when (ev -> '$.Option') is not null then 'Option'
            when (ev -> '$.Frais_Divers') is not null then 'Frais_Divers'
        end as classe_ev,
        coalesce(
            ev -> '$.Acheminement[0]',
            ev -> '$.Prestations[0]',
            ev -> '$.Option[0]',
            ev -> '$.Frais_Divers[0]'
        ) as cl
    from ev
)

select
    sl ->> '$.Num_Sous_Lot'                     as num_sous_lot,
    sl ->> '$.Type_Facturation'                 as type_facturation,
    sl ->> '$.Motif_Rectif'                     as motif_rectif,
    sl ->> '$.Id_PRM'                           as pdl,
    sl ->> '$.Type_PRM'                         as type_prm,
    sl ->> '$.Code_Segmentation_ERDF'           as code_segmentation_erdf,
    cast(sl ->> '$.Puissance_Ponderee' as double) as puissance_ponderee_kva,
    sl ->> '$.Autoproducteur'                   as autoproducteur,
    sl ->> '$.Tarif_Souscrit'                   as tarif_souscrit,
    ev ->> '$.Id_EV'                            as id_ev,
    ev ->> '$.Libelle_EV'                       as libelle_ev,
    ev ->> '$.Code_Recapitulatif'               as code_recapitulatif,
    ev ->> '$.CSPE_Applicable'                  as cspe_applicable,
    ev ->> '$.Taux_TVA_Applicable'              as taux_tva_applicable,
    ev ->> '$.Code_Debit_Credit'                as code_debit_credit,
    classe_ev,
    cast(cl ->> '$.Date_Debut' as date)         as date_debut,
    cast(cl ->> '$.Date_Fin' as date)           as date_fin,
    cast(cl ->> '$.Date_Effet' as date)         as date_effet,
    cast(cl ->> '$.Date_Envoi' as date)         as date_envoi,
    cast(cl ->> '$.Date_Souscription' as date)  as date_souscription,
    cl ->> '$.Num_Dossier'                      as num_dossier,
    cl ->> '$.Unite_Quantite'                   as unite,
    cast(cl ->> '$.Quantite' as double)         as quantite,
    cast(cl ->> '$.Prix_Unitaire' as double)    as prix_unitaire,
    cast(cl ->> '$.Montant_HT' as double)       as montant_ht,
    flux,
    num_facture,
    date_facture
from cl
