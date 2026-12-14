package com.example.producer.store;

import com.example.producer.model.PublishedOrderRecord;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Component
public class PublishedOrderStore {

    private final List<PublishedOrderRecord> records = new CopyOnWriteArrayList<>();

    public void add(PublishedOrderRecord record) {
        records.add(record);
    }

    public List<PublishedOrderRecord> findAll() {
        return List.copyOf(records);
    }

    public void clear() {
        records.clear();
    }
}
