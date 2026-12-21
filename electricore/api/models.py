"""
Modèles de données pour l'API ElectriCore.
Définit les structures de données Pydantic pour les réponses API.
"""

from datetime import date, datetime

from pydantic import BaseModel, ConfigDict, Field

# Modèles ingestion


class IngestionRunRequest(BaseModel):
    """Corps de la requête pour lancer le pipeline d'ingestion."""

    mode: str = Field("test", description="Mode d'exécution : test | r151 | all | reset")


class IngestionJobResponse(BaseModel):
    """Statut d'un job d'ingestion."""

    model_config = ConfigDict(from_attributes=True)

    id: str = Field(..., description="Identifiant unique du job")
    mode: str = Field(..., description="Mode d'exécution utilisé")
    status: str = Field(..., description="Statut : running | completed | failed")
    started_at: datetime = Field(..., description="Horodatage de démarrage")
    finished_at: datetime | None = Field(None, description="Horodatage de fin")
    error: str | None = Field(None, description="Message d'erreur si failed")
    output: str | None = Field(None, description="Sortie stdout/stderr du pipeline")


# Modèles taxes


class MillesimeResponse(BaseModel):
    """Millésime d'un registre de taux régulés (ADR-0024) : dernière ligne entrée en vigueur."""

    taxe: str = Field(..., description="Registre : TURPE | Accise | CTA")
    date_vigueur: date = Field(..., description="Date d'entrée en vigueur de la dernière ligne")
    reference: str = Field(..., description="Référence réglementaire (texte fondateur + lien public)")
    valeur: float | None = Field(None, description="Taux scalaire si la taxe en a un (None pour une grille)")
    unite: str | None = Field(None, description="Unité du taux scalaire (€/MWh, %)")


class PeremptionResponse(BaseModel):
    """Avertissement de péremption d'un taux régulé (#186, ADR-0024) — warning, jamais d'auto-correction."""

    taxe: str = Field(..., description="Registre concerné : TURPE | Accise")
    attendu_depuis: date = Field(..., description="Jalon du rythme attendu resté sans nouvelle ligne")
    dernier_start: date = Field(..., description="Dernière entrée en vigueur connue")
    consigne: str = Field(..., description="Quoi vérifier (délibération CRE, loi de finances)")
    message: str = Field(..., description="Message prêt à afficher")


# Modèles périmètre — affaires SGE (#641)


class AffaireOuverte(BaseModel):
    """Affaire SGE non soldée (X12/X13) du cockpit read-only (#276) : dernier état + ancienneté."""

    affaire_id: str = Field(..., description="Identifiant de l'affaire SGE")
    origine: str = Field(..., description="initiee (X12) | recue (X13)")
    prestation: str | None = Field(None, description="Code prestation (absent pour une réclamation, #762)")
    prestation_libelle: str | None = Field(None, description="Libellé de la prestation")
    est_reclamation: bool = Field(..., description="Réclamation (M009) sans bloc demande")
    pdl: str | None = Field(None, description="Point de livraison")
    segment: str | None = Field(None, description="Segment clientèle (C5, C4…)")
    dernier_etat: str = Field(..., description="Code d'état du dernier jalon")
    dernier_etat_libelle: str | None = Field(None, description="Libellé d'état du dernier jalon")
    dernier_jalon_date: datetime = Field(..., description="Horodatage du dernier jalon")
    premier_jalon_date: datetime = Field(..., description="Horodatage du premier jalon (dépôt)")
    anciennete_jours: int = Field(..., description="Jours écoulés depuis le premier jalon")


class AffairesOuvertesResponse(BaseModel):
    """Réponse de `GET /perimetre/affaires` : affaires triées par ancienneté décroissante."""

    affaires: list[AffaireOuverte]


# Modèles check Odoo pré-facturation (#642, PRD #552) — contrat de wire interne, bot-only.
# Seules les colonnes déclarées traversent le wire (pydantic ignore le reste du DataFrame).


class CheckOdooCommande(BaseModel):
    """sale.order énergie à qui il manque un champ (RSC ou date CFNE)."""

    name: str = Field(..., description="Référence de la commande (sale.order)")
    url: str = Field(..., description="Lien direct vers l'enregistrement Odoo")


class CheckOdooFacture(BaseModel):
    """Facture encore en draft d'une commande énergie."""

    name: str = Field(..., description="Référence de la commande (sale.order)")
    name_account_move: str = Field(..., description="Référence de la facture (account.move)")
    url: str = Field(..., description="Lien direct vers la facture Odoo")


class CheckOdooBrouillon(BaseModel):
    """Brouillon énergie hors date-ancre courante ou sans date (#564, ADR-0055)."""

    name: str = Field(..., description="Référence de la commande (sale.order)")
    name_account_move: str = Field(..., description="Référence du brouillon (account.move)")
    url: str = Field(..., description="Lien direct vers le brouillon Odoo")
    invoice_date: str | None = Field(..., description="Date de facture fautive (None = absente)")


class CheckOdooLisse(BaseModel):
    """Contrat lissé avec une ligne énergie (Base/HP/HC) à quantité 1."""

    name: str = Field(..., description="Référence de la commande (sale.order)")
    categ_names: list[str] = Field(..., description="Catégories de produit concernées (Base, HP, HC)")
    url: str = Field(..., description="Lien direct vers l'enregistrement Odoo")


class CheckOdooResult(BaseModel):
    """Résultat de `GET /facturation/check/odoo` : anomalies Odoo avant campagne."""

    rsc_manquante: list[CheckOdooCommande]
    cfne_manquante: list[CheckOdooCommande]
    invoicing_state_counts: dict[str, int] = Field(..., description="Répartition des x_invoicing_state")
    factures_draft: list[CheckOdooFacture]
    lisses_quantite_1: list[CheckOdooLisse]
    brouillons_hors_ancre: list[CheckOdooBrouillon]
