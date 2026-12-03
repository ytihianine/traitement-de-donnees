

select
    sbl.id_row,
    sbl.code_bat_ter,
	sbl.france_etranger,
	sbl.metropole_outremer,
	sbl.code_insee_normalise,
	sbl.adresse_source,
	sbl.adresse_normalisee,
	sbl.commune_source,
	sbl.commune_normalisee,
	sbl.commune_mef_hmef,
	sbl.num_departement_source,
	sbl.num_departement_normalisee,
	sbl.code_iso_departement_normalise,
	sbl.code_iso_region_normalise,
	sbl.latitude,
	sbl.longitude,
    sbl.import_timestamp,
    sbl.snapshot_id,
    sbl.snapshot_id_parent,
    -- Département
    csdrc.departement_code_iso_3166_2,
    csdrc.categorie_division,
    csdrc.departement_type_contour,
    csdrc.departement_coordonnees,
    -- Région
    csdrc.region_libelle,
    csdrc.region_code_iso_3166_2,
    csdrc.region_type_contour,
    csdrc.region_coordonnees
from {{ source('siep', 'bien_localisation') }} as sbl
left join {{ source('commun_silver', 'departement_region_complet') }} as csdrc
    on sbl.num_departement_normalisee = csdrc.dep
