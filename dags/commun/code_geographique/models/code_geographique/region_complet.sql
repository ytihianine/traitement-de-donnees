
select
    r.id,
    r.reg,
    r.libelle,
    r.ncc,
    r.tncc,
    r.nccenr,
    r.cheflieu,
    ccir.code_iso_3166_2 as code_iso_3166_2,
    ccir.categorie_division,
    crg.type_contour,
    crg.coordonnees
from {{ source('commun', 'region') }} as r
left join {{ source('commun', 'code_iso_region') }} as ccir
    on r.libelle = ccir.libelle
left join {{ source('commun', 'region_geojson') }} as crg
    on r.libelle = crg.libelle
