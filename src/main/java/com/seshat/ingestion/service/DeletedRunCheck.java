package com.seshat.ingestion.service;

public interface DeletedRunCheck {

    boolean isDeletedOrDeleting(String runId, String sourceId);
}
