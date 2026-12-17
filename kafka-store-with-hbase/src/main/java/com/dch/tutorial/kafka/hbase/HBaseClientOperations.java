package com.dch.tutorial.kafka.hbase;

import com.dch.tutorial.kafka.config.HBaseConfig;
import com.dch.tutorial.kafka.model.User;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Basic HBase client operations.
 *
 * @author David.Christianto
 */
public class HBaseClientOperations implements UserStore {

    public static final String TABLE_NAME = "user";
    public static final byte[] FAMILY_NAME = Bytes.toBytes("name");
    public static final byte[] FAMILY_CONTACT_INFO = Bytes.toBytes("contactInfo");
    public static final byte[] QUALIFIER_FIRST = Bytes.toBytes("first");
    public static final byte[] QUALIFIER_LAST = Bytes.toBytes("last");
    public static final byte[] QUALIFIER_EMAIL = Bytes.toBytes("email");

    private final TableName tableName = TableName.valueOf(TABLE_NAME);

    /**
     * Method used to check if table is exist in HBase or not.
     *
     * @return true if table exists and vice versa.
     * @throws IOException Error occurred when check existing table in HBase.
     */
    public boolean isTableExists() throws IOException {
        try (Admin admin = HBaseConfig.getConnection().getAdmin()) {
            return admin.tableExists(tableName);
        }
    }

    /**
     * Method used to initialize HBase table.
     *
     * @throws IOException If error occurred when HBase client failed to initialize table.
     */
    @Override
    public void init() throws IOException {
        if (!isTableExists()) {
            createTable();
        }
    }

    /**
     * Create the table with two column families.
     *
     * @throws IOException Error occurred when create the table.
     */
    public void createTable() throws IOException {
        TableDescriptor tableDescriptor = TableDescriptorBuilder.newBuilder(tableName)
                .setColumnFamily(ColumnFamilyDescriptorBuilder.of("name"))
                .setColumnFamily(ColumnFamilyDescriptorBuilder.of("contactInfo"))
                .build();
        try (Admin admin = HBaseConfig.getConnection().getAdmin()) {
            admin.createTable(tableDescriptor);
        }
    }

    /**
     * Add each user to the table. <br/>
     * Use the `name` column family for the name. <br/>
     * Use the `contactInfo` column family for the email
     *
     * @throws IOException When a write fails. Users before it may already be written; writing again is safe.
     */
    @Override
    public void put(List<User> users) throws IOException {
        try (Table table = HBaseConfig.getConnection().getTable(tableName)) {
            for (User user : users) {
                Put put = new Put(Bytes.toBytes(user.getId()));
                put.addColumn(FAMILY_NAME, QUALIFIER_FIRST, Bytes.toBytes(user.getFirstName()));
                put.addColumn(FAMILY_NAME, QUALIFIER_LAST, Bytes.toBytes(user.getLastName()));
                put.addColumn(FAMILY_CONTACT_INFO, QUALIFIER_EMAIL, Bytes.toBytes(user.getEmail()));
                table.put(put);
            }
        }
    }

    /**
     * Method used to scan all data in selected table.
     *
     * @return List of user.
     * @throws IOException Error occurred when scanning data in HBase table.
     */
    @Override
    public List<User> scan() throws IOException {
        List<User> users = new ArrayList<>();
        try (Table table = HBaseConfig.getConnection().getTable(tableName);
             ResultScanner scanner = table.getScanner(new Scan())) {
            for (Result result : scanner) {
                User user = new User();
                user.setId(Bytes.toLong(result.getRow()));
                user.setFirstName(Bytes.toString(result.getValue(FAMILY_NAME, QUALIFIER_FIRST)));
                user.setLastName(Bytes.toString(result.getValue(FAMILY_NAME, QUALIFIER_LAST)));
                user.setEmail(Bytes.toString(result.getValue(FAMILY_CONTACT_INFO, QUALIFIER_EMAIL)));
                users.add(user);
            }
        }
        return users;
    }

    /**
     * Method used to delete the table.
     *
     * @throws IOException Error occurred when deleting the table.
     */
    @Override
    public void deleteTable() throws IOException {
        try (Admin admin = HBaseConfig.getConnection().getAdmin()) {
            if (admin.tableExists(tableName)) {
                admin.disableTable(tableName);
                admin.deleteTable(tableName);
            }
        }
    }

    /**
     * Close the shared HBase connection.
     */
    @Override
    public void close() throws IOException {
        HBaseConfig.close();
    }
}
