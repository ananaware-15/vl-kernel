package com.tracelink.dnp.sdk.database.worldview.model;

/**
 *
 */
public class GeoCode {

    public GeoCode() {}

    public GeoCode(double lat, double lon) {
        this.lat = lat;
        this.lon = lon;
    }

    public double lat;
    public double lon;

    @Override
    public String toString() {
        return "GeoCode{"
                + "lat=" + lat
                + ", lon=" + lon + '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        GeoCode geoCode = (GeoCode) o;

        return Double.compare(geoCode.lat, lat) == 0
                && Double.compare(geoCode.lon, lon) == 0;
    }

    @Override
    public int hashCode() {
        int result;
        long temp;
        temp = Double.doubleToLongBits(lat);
        result = (int) (temp ^ (temp >>> 32));
        temp = Double.doubleToLongBits(lon);
        result = 31 * result + (int) (temp ^ (temp >>> 32));
        return result;
    }
}

