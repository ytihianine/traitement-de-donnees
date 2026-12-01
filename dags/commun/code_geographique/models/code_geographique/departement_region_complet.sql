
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
    cdg.coordonnees as departement_coordonnees,
    r.libelle as region_libelle,
    crir.code_iso_3166_2 as region_code_iso_3166_2,
    crg.type_contour as region_type_contour,
    crg.coordonnees as region_coordonnees
from {{ source('commun', 'departement') }} as d
left join {{ source('commun', 'code_iso_departement') }} as ccir
    on d.libelle = ccir.libelle
left join {{ source('commun', 'departement_geojson') }} as cdg
    on d.libelle = cdg.libelle
left join {{ source('commun', 'region') }} as r
    on d.reg = r.reg
left join {{ source('commun', 'code_iso_region') }} as crir
    on r.libelle = crir.libelle
left join {{ source('commun', 'region_geojson') }} as crg
    on r.libelle = crg.libelle
