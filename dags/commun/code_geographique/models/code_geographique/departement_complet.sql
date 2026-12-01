
select
    d.id,
    d.dep,
    d.reg,
    d.libelle,
    d.ncc,
    d.tncc,
    d.nccenr,
    d.cheflieu,
    ccir.code_iso_3166_2 as departement_code_iso_3166_2,
    ccir.categorie_division,
    cdg.type_contour as departement_type_contour,
    cdg.coordonnees as departement_coordonnees
from {{ source('commun', 'departement') }} as d
left join {{ source('commun', 'code_iso_departement') }} as ccir
    on d.libelle = ccir.libelle
left join {{ source('commun', 'departement_geojson') }} as cdg
    on d.libelle = cdg.libelle
