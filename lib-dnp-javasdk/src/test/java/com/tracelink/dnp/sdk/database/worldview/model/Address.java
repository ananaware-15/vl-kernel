package com.tracelink.dnp.sdk.database.worldview.model;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 *
 */
public class Address implements Payload {

    String street1;
    String street2;
    String city;
    String state;
    String country;
    String postalCode;
    GeoCode geoCode;

    @Override
    public String toString() {
        final StringBuilder sb = new StringBuilder("Address{");
        sb.append("street1='").append(street1).append('\'');
        sb.append(", street2='").append(street2).append('\'');
        sb.append(", city='").append(city).append('\'');
        sb.append(", state='").append(state).append('\'');
        sb.append(", country='").append(country).append('\'');
        sb.append(", postalCode='").append(postalCode).append('\'');
        sb.append(", geoCode=").append(geoCode);
        sb.append('}');
        return sb.toString();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Address)) return false;
        Address address = (Address) o;
        return Objects.equals(street1, address.street1) &&
                Objects.equals(street2, address.street2) &&
                Objects.equals(city, address.city) &&
                Objects.equals(state, address.state) &&
                Objects.equals(country, address.country) &&
                Objects.equals(postalCode, address.postalCode) &&
                Objects.equals(geoCode, address.geoCode);
    }

    @Override
    public int hashCode() {
        return Objects.hash(street1, street2, city, state, country, postalCode, geoCode);
    }

    public static Address address() {
        Address address = new Address();
        address.city = "Paris";
        address.geoCode = new GeoCode(41.0, 23.4);
        address.country = "France";
        address.street1 = "Champs Elysee";
        address.postalCode = "11111111";
        address.state = "Provence";
        return address;
    }

    public static List<Address> addresses(int count) {
        List<Address> addresses = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            addresses.add(Address.address());
        }
        return addresses;
    }

    public String getStreet1() {
        return street1;
    }

    public String getStreet2() {
        return street2;
    }

    public void setStreet2(String street2) {
        this.street2 = street2;
    }

    public String getCity() {
        return city;
    }

    public String getState() {
        return state;
    }

    public String getCountry() {
        return country;
    }

    public String getPostalCode() {
        return postalCode;
    }

    public GeoCode getGeoCode() {
        return geoCode;
    }

    public void setCity(String city) {
        this.city = city;
    }
}

