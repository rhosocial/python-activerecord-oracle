# src/rhosocial/activerecord/backend/impl/oracle/mixins/spatial.py
class OracleSpatialMixin(object):
    """Oracle Spatial (SDO_GEOMETRY) dialect mixin.

    Oracle Spatial is the de-facto richest commercial spatial database,
    exposing geometry storage through the ``SDO_GEOMETRY`` object type in
    the ``MDSYS`` schema and spatial indexing via the ``MDSYS.SPATIAL_INDEX``
    indextype. This mixin provides the capability queries for the features.
    """

    #: No group-level master gate: each member probe answers its own question.
    __capability_gate__ = False

    def supports_spatial_type(self) -> bool:
        """Return whether SDO_GEOMETRY spatial types are supported."""
        return True

    def supports_spatial_index(self) -> bool:
        """Return whether spatial indexes are supported.

        Oracle Spatial indexes are created through the DDL clause
        ``INDEXTYPE IS MDSYS.SPATIAL_INDEX`` on a spatially-typed column.
        """
        return True

    def supports_srs(self) -> bool:
        """Return whether an SRID coordinate reference system is supported.

        The ``SDO_GEOMETRY`` object stores the coordinate reference system
        identifier in its embedded ``SDO_SRID`` attribute.
        """
        return True

    def supports_3d_geometry(self) -> bool:
        """Return whether 3D geometry storage is supported."""
        return True

    def supports_geodetic_index(self) -> bool:
        """Return whether geodetic (lon/lat) spatial indexes are supported."""
        return True
