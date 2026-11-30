"""
Copyright (C) 2025 Lumesof Inc. All Rights Reserved.
You may not use, distribute, or modify this code without explicit
written permission from Lumesof.
"""
""" A module to simplify interacting with our data store.

This module implements the specific functionality used by Lumesof cloud backend
for interacting with our non-SQL database. This functionality includes:
    * Ability to add key-value pairs
    * Ability to retrieve a singular key-value pair
    * Ability to delete a key-value pair
    * Ability to retrieve multiple key-value pairs
"""
from google.cloud import datastore
from typing import Any, Dict, Optional

import base64
import os

class DataStore:
    """ A class for representing a datastore client.
    
    A client is responsible for authenticating with the Firestore API
    endpoint. 
    """
    def __init__(self, *, credentials = None, project_id: str):
        if credentials:
            self.client = datastore.Client(project=project_id, credentials=credentials)
        else:
            self.client = datastore.Client(project=project_id)
    
    """ A class method that generates a random base 64, 256 bit (32 byte) uuid"""
    @classmethod
    def generateUuid(cls):
        # 256 bits = 32 bytes
        raw_bytes = os.urandom(32)  # Generate 32 random bytes
        b64 = base64.urlsafe_b64encode(raw_bytes).rstrip(b'=').decode('utf-8')
        return b64

    """ Adds a key-value pair to the data store """
    def put(self, kind: str, data: Dict[str, Any]):
        uuid = DataStore.generateUuid()
        key = self.client.key(kind, uuid)
        entity = datastore.Entity(key=key)
        entity.update(data)
        self.client.put(entity)
        return uuid

    """ Retrieves a specific key-value pair from the data store"""
    def get(self, kind: str, uuid: str) -> Optional[Dict[str, Any]]:
        print(f"get invoked with kind = {kind}, uuid = {uuid}")
        key = self.client.key(kind, uuid)
        print(f"get invoked with key = {key}")
        entity = self.client.get(key)
        if entity:
            return dict(entity)
        else:
            print("Key not found")
            return None

    """ Deletes a specific key-value pair from the data store"""
    def delete(self, kind: str, uuid: str):
        print(f"delete invoked with kind = {kind}, uuid = {uuid}")
        key = self.client.key(kind, uuid)
        print(f"delete invoked with key = {key}")
        entity = self.client.get(key)
        if entity:
            self.client.delete(key)
        else:
            print("Key not found")

    """ Retrieves one or more key-value pairs based on filters that are passed in 
        If there are no filters passed in, all values in the table are returned    
    """
    def query(self, kind: str, filters: list = []) -> list:
        query = self.client.query(kind=kind)

        if filters:
            for prop, op, value in filters:
                query.add_filter(prop, op, value)

        results = []
        for entity in query.fetch():
            entity_dict = dict(entity)
            entity_dict['__key__'] = entity.key.name or entity.key.id
            results.append(entity_dict)

        return results

