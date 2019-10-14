package com.tracelink.dnp.sdk.context;

import java.util.List;

/**
 *  POJO used for applications to load their initial data to Worldview.
 *  dataspace - which dataspace that want to load the data
 *  seedData - a list of SeedDataEntry
 */
public class ModuleSeedData {

    String dataspace;
    List<SeedDataEntry> seedData;

    public String getDataspace() {
        return dataspace;
    }

    public void setDataspace(String dataspace) {
        this.dataspace = dataspace;
    }

    public List<SeedDataEntry> getSeedData() {
        return seedData;
    }

    public void setSeedData(List<SeedDataEntry> seedData) {
        this.seedData = seedData;
    }

    /**
     * SeedDataEntry - represent one data record.
     * schema - the schema of the data record
     * data   - the json string of the data record
     */
    public static class SeedDataEntry {
        String schema;
        String data;

        public String getSchema() {
            return schema;
        }

        public void setSchema(String schema) {
            this.schema = schema;
        }

        public String getData() {
            return data;
        }

        public void setData(String data) {
            this.data = data;
        }
    }
}
