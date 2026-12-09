# Swift Storage adapter 

The Swift storage adapter supports various ways of communicating with a CEPH Cluster using the Swift API. 

* [Swift](https://docs.ceph.com/docs/master/radosgw/swift/) implementation
## configuration

The following StorageAdapter implementations are provided:

|fully qualified class name|description|
|--------------------------|-----------|
|org.opencadc.inventory.storage.swift.SwiftStorageAdapter|stores files with opaque keys via OpenStack SWIFT API|

This class name will be used to configure critwall, minoc, and tantar at a CEPH storage site. There
are currently no configuration options that would differ when using this adapter with different tools
at a storage site, so the configuration file (see below) should be identical.

### cadc-storage-adapter-swift.properties

This library is configured via a properties file in `{user.home}/config`.
```
# configure storage usage
org.opencadc.inventory.storage.swift.SwiftStorageAdapter.bucketLength={length of generated StorageLocation.storageBucket}
org.opencadc.inventory.storage.swift.SwiftStorageAdapter.bucketName={Swift container}
org.opencadc.inventory.storage.swift.SwiftStorageAdapter.multiBucket={false|true}

# configure connection to back end storage
org.opencadc.inventory.storage.swift.SwiftStorageAdapter.authMethod={BASIC|APP_CREDENTIAL}
org.opencadc.inventory.storage.swift.SwiftStorageAdapter.authEndpoint={auth endpoint}

# swift authentication credentials (if using swift auth)
org.opencadc.inventory.storage.swift.SwiftStorageAdapter.username={Swift API username to authenticate}
org.opencadc.inventory.storage.swift.SwiftStorageAdapter.key={Swift API key to authenticate}

# keystone application credentials (if using keystone authentication)
org.opencadc.inventory.storage.swift.SwiftStorageAdapter.applicationCredentialID={Keystone application credential ID}
org.opencadc.inventory.storage.swift.SwiftStorageAdapter.applicationCredentialSecret={Keystone application credential secret}

REMOVED: org.opencadc.inventory.storage.swift.SwiftStorageAdapter.preserveNamespace = {namespace}
```

## multiBucket: true or false
In all cases, the `StorageLocation.storageBucket` value is a random hex string of length `bucketLength`;
this will dynamically assign up to 16^{bucketLength} logical buckets.

With multiBucket=false, a single bucket with the specified `bucketName` will be used to store all objects. The logical
bucket (hex string) will be used as part of the prefix for the object ID so that searching by prefix is efficient.

With multiBucket=true, buckets will be dynamically created with the specified `bucketName` (as a prefix) and the
logical bucket name, so this eventually creates 16^{bucketLength} real buckets in CEPH (~evenly populated). 

For example, with `bucketName=my-bucket` and `bucketLength=3` the adapter will eventually create 4096 buckets with names from `my-bucket-000` to `my-bucket-fff`. That should be sufficient for 1 billion files (~256K per bucket).

Note: The optional `preserveNamespace` key  has been removed. This setting is now part of the StorageAdapter API and
must be configured directly in `minoc` and `tantar`.

## limitations
It is generally a bad idea to create other buckets in the same account and a really bad idea to make other
buckets that start with `bucketName` - that is highly likely to break things horribly and cause a dumpster fire.

## authMethod: BASIC or APP_CREDENTIAL
The `authMethod` sets how the adapter authenticates with the Swift API. If it's not set, the adapter uses `BASIC`.

With authMethod=BASIC, the adapter uses Swift v1 authentication. It sends `username` and `key` to the `authEndpoint`.

With authMethod=APP_CREDENTIAL, the adapter uses a Keystone application credential. It sends `applicationCredentialID` and
`applicationCredentialSecret` to the `authEndpoint`, which must be the Keystone identity endpoint.

You only need the credentials for the method you choose. The others are ignored.
