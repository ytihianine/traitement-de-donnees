
select
    c.id,
    c.dep,
    c.reg,
    c.libelle,
    c.arr,
    c.can,
    c.com,
    c.ncc,
    c.ctcd,
    c.tncc,
    c.nccenr,
    c.typecom,
    c.comparent,
    cdept.libelle as departement,
    cdept.ncc as departement_ncc,
    cdept.tncc as departement_tncc,
    cdept.nccenr as departement_nccenr,
    cdept.cheflieu as departement_cheflieu,
    ccir.code_iso_3166_2 as departement_code_iso_3166_2,
    ccir.categorie_division as departement_categorie_division,
    cdg.type_contour as departement_type_contour,
    cdg.coordonnees as departement_coordonnees,
    creg.libelle as region,
    creg.ncc as region_ncc,
    creg.tncc as region_tncc,
    creg.nccenr as region_nccenr,
    creg.cheflieu as region_cheflieu,
    crir.code_iso_3166_2 as region_code_iso_3166_2,
    crir.categorie_division as region_categorie_division,
    crg.type_contour as region_type_contour,
    crg.coordonnees as region_coordonnees
from {{ source('commun', 'commune') }} as c
left join {{ source('commun', 'departement') }} as cdept
    on c.dep = cdept.dep
left join {{ source('commun', 'region') }} as creg
    on c.reg = creg.reg
left join {{ source('commun', 'code_iso_departement') }} as ccir
    on cdept.libelle = ccir.libelle
left join {{ source('commun', 'code_iso_region') }} as crir
    on creg.libelle = crir.libelle
left join {{ source('commun', 'departement_geojson') }} as cdg
    on cdept.libelle = cdg.libelle
left join {{ source('commun', 'region_geojson') }} as crg
    on creg.libelle = crg.libelle
