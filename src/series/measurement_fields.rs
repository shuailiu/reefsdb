use std::{
    collections::HashMap,
    fs,
    io::{ErrorKind, Read, Write},
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    sync::{Arc, atomic},
};

use crate::common::to_string;
use crate::models::FieldType;
use parking_lot::{Mutex, RwLock};
use prost::Message;
// use bytes::{Buf, BufMut};
// use integer_encoding::VarInt;
// use crate::models;
// // use parking_lot::{RwLock, RwLockWriteGuard, RwLockReadGuard};
use snafu::{ResultExt, Snafu, ensure};

use super::meta;

// FIELDS_INDEX_MAGIC_NUMBER is the file magic number for the fields index file.
const FIELDS_INDEX_MAGIC_NUMBER: [u8; 4] = [0, 6, 1, 3];

/// Error type for Shard.
#[derive(Debug, Snafu)]
pub enum Error {
    /// IO error.
    #[snafu(display("integer encode/decode error: {}", source))]
    IOError { source: std::io::Error },

    /// FieldOverflow is returned when too many fields are created on a measurement.
    #[snafu(display("field overflow"))]
    FieldOverflow,

    // FieldTypeConflict is returned when a new field already exists with a different type.
    #[snafu(display("field type conflict"))]
    FieldTypeConflict,

    // ErrFieldNotFound is returned when a field cannot be found.
    #[snafu(display("field not found"))]
    FieldNotFound,

    // ErrFieldUnmappedID is returned when the system is presented, during decode, with a field ID
    // there is no mapping for.
    #[snafu(display("field ID not mapped"))]
    FieldUnmappedID,

    // ErrUnknownFieldsFormat is returned when the fields index file is not identifiable by
    // the file's magic number.
    #[snafu(display("unknown field index format"))]
    UnknownFieldsFormat,

    // ErrUnknownFieldType is returned when the type of a field cannot be determined.
    #[snafu(display("unknown field type"))]
    UnknownFieldType,

    /// Prost encode error.
    #[snafu(display("prost error: {}", source))]
    ProstEncode { source: prost::EncodeError },

    /// Prost decode error.
    #[snafu(display("prost error: {}", source))]
    ProstDecode { source: prost::DecodeError },
}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Error {
        Error::IOError { source: err }
    }
}

/// Result type for Shard.
pub type Result<T, E = Error> = std::result::Result<T, E>;

// FIXME:
/// MeasurementFields holds the fields of a measurement and their codec.
#[derive(Default)]
pub struct MeasurementFields {
    lock: Mutex<()>,
    fields: atomic::AtomicPtr<HashMap<String, Field>>,
}

impl MeasurementFields {
    /// Returns an initialised *MeasurementFields value.
    pub fn new() -> Self {
        let fields = Box::new(HashMap::<String, Field>::new());
        let fields_ptr = Box::into_raw(fields);

        MeasurementFields {
            lock: Mutex::new(()),
            fields: atomic::AtomicPtr::new(fields_ptr),
        }
    }

    pub fn field_keys(&self) -> Vec<String> {
        let fields_ptr = self.fields.load(atomic::Ordering::SeqCst);
        // let fields = unsafe { Box::from_raw(fields_ptr) };
        let fields = unsafe { &mut *fields_ptr };

        let mut a = vec![];
        for (k, _) in fields.iter() {
            a.push(k.clone());
        }

        // let old = self.fields
        //     .swap(Box::into_raw(fields), atomic::Ordering::SeqCst);
        // unsafe {
        //     drop(Box::from_raw(old));
        // }
        a.sort();
        a
    }

    /// Estimates the memory footprint of this MeasurementFields, in bytes.
    pub fn bytes(&self) -> i64 {
        todo!("implement me");
    }

    /// Creates a new field with an autoincrementing ID.
    /// Returns an error if 255 fields have already been created on the measurement or
    /// the fields already exists with a different type.
    pub fn create_field_if_not_exists(&self, name: &[u8], typ: FieldType) -> Result<()> {
        {
            let fields_ptr = self.fields.load(atomic::Ordering::SeqCst);
            let fields = unsafe { &*fields_ptr };

            // Ignore if the field already exists.
            if let Some(f) = fields.get(unsafe { std::str::from_utf8_unchecked(name) }) {
                ensure!(f.typ == typ, FieldTypeConflictSnafu);

                // let old = self.fields
                //     .swap(Box::into_raw(fields), atomic::Ordering::SeqCst);
                // unsafe {
                //     drop(Box::from_raw(old));
                // }

                return Ok(());
            }

            // let old = self.fields
            //     .swap(Box::into_raw(fields), atomic::Ordering::SeqCst);
            // unsafe {
            //     drop(Box::from_raw(old));
            // }
        }

        let lock = self.lock.lock();
        // Re-check field and type under write lock.
        let fields_ptr = self.fields.load(atomic::Ordering::SeqCst);
        let mut fields = unsafe { &mut *fields_ptr };
        if let Some(f) = fields.get(unsafe { std::str::from_utf8_unchecked(name) }) {
            ensure!(f.typ == typ, FieldTypeConflictSnafu);

            // let old = self.fields
            //     .swap(Box::into_raw(fields), atomic::Ordering::SeqCst);

            // unsafe {
            //     drop(Box::from_raw(old));
            // }

            return Ok(());
        }

        // let mut field_update = Box::new(HashMap::new());
        // for (k, v) in fields.iter() {
        //     field_update.insert(k.clone(), v.clone());
        // }
        // Create and append a new field.
        let f = Field {
            id: (fields.len() + 1) as u8,
            name: to_string!(name),
            typ,
        };
        // field_update.insert(String::from_utf8(name.into()).unwrap(), f);

        fields.insert(to_string!(name), f);

        // let old = self.fields
        //     .swap(Box::into_raw(fields), atomic::Ordering::SeqCst);
        // unsafe {
        //     drop(Box::from_raw(old));
        // }
        Ok(())
    }

    pub fn field_n(&self) -> i64 {
        let fields_ptr = self.fields.load(atomic::Ordering::SeqCst);
        let fields = unsafe { &*fields_ptr };

        fields.len() as i64
    }

    /// Returns the field for name, or nil if there is no field for name.
    pub fn field(&self, name: &str) -> Option<Field> {
        let fields_ptr = self.fields.load(atomic::Ordering::SeqCst);
        let fields = unsafe { &*fields_ptr };

        fields.get(name).cloned()
    }

    pub fn has_field(&self, name: &str) -> bool {
        let fields_ptr = self.fields.load(atomic::Ordering::SeqCst);
        let fields = unsafe { &*fields_ptr };

        let b = fields.contains_key(name);

        fields.contains_key(name)
    }

    /// Returns the field for name, or nil if there is no field for name.
    /// FieldBytes should be preferred to Field when the caller has a []byte, because
    /// it avoids a string allocation, which can't be avoided if the caller converts
    /// the []byte to a string and calls Field.
    pub fn field_bytes(&self, name: &[u8]) -> Option<Field> {
        let fields_ptr = self.fields.load(atomic::Ordering::SeqCst);
        let fields = unsafe { &*fields_ptr };

        fields
            .get(unsafe { std::str::from_utf8_unchecked(name) })
            .cloned()
    }

    /// Returns the set of fields and their types for the measurement.
    pub fn field_set(&self) -> HashMap<String, FieldType> {
        let fields_ptr = self.fields.load(atomic::Ordering::SeqCst);
        let fields = unsafe { &*fields_ptr };

        let mut field_types = HashMap::new();
        for (k, v) in fields.iter() {
            field_types.insert(k.clone(), v.typ);
        }

        field_types
    }

    pub fn for_each_field<F>(&self, mut f: F)
    where
        F: FnMut(&str, FieldType) -> bool,
    {
        let fields_ptr = self.fields.load(atomic::Ordering::SeqCst);
        let fields = unsafe { &*fields_ptr };

        for (name, field) in fields.iter() {
            if !f(name, field.typ) {
                // self.fields
                //     .store(Box::into_raw(fields), atomic::Ordering::SeqCst);

                return;
            }
        }

        // self.fields
        //     .store(Box::into_raw(fields), atomic::Ordering::SeqCst);
    }
}

// MeasurementFieldSet represents a collection of fields by measurement.
// This safe for concurrent use.
#[derive(Default)]
pub struct MeasurementFieldSet {
    // path is the location to persist field sets
    path: PathBuf,
    inner: RwLock<MeasurementFieldSetInner>,
}

#[derive(Default)]
struct MeasurementFieldSetInner {
    fields: HashMap<String, Arc<MeasurementFields>>,
    // ephemeral counters for updating the file on disk
    memory_version: u64,
    written_version: u64,
}

impl MeasurementFieldSet {
    pub fn new(path: impl Into<PathBuf>) -> Result<Self> {
        let fs = Self {
            path: path.into(),
            ..Default::default()
        };

        fs.load()?;

        Ok(fs)
    }

    /// Estimates the memory footprint of this MeasurementFieldSet, in bytes.
    pub fn bytes(&self) -> usize {
        todo!("implement me");
    }

    /// Returns fields for a measurement by name.
    pub fn fields(&self, name: &[u8]) -> Option<Arc<MeasurementFields>> {
        let inner = self.inner.read();
        inner
            .fields
            .get(unsafe { std::str::from_utf8_unchecked(name) })
            .cloned()
    }

    /// Returns fields for a measurement by name.
    pub fn fields_by_string(&self, name: &str) -> Option<Arc<MeasurementFields>> {
        let inner = self.inner.read();
        inner.fields.get(name).cloned()
    }

    /// Returns fields for a measurement by name.
    pub fn create_fields_if_not_exists(&self, name: &[u8]) -> Arc<MeasurementFields> {
        {
            let inner = self.inner.read();
            if let Some(mf) = inner
                .fields
                .get(unsafe { std::str::from_utf8_unchecked(name) })
            {
                return Arc::clone(mf);
            }
        }

        let mut inner = self.inner.write();
        let mf = {
            if let Some(mf) = inner
                .fields
                .get(unsafe { std::str::from_utf8_unchecked(name) })
            {
                Arc::clone(&mf)
            } else {
                let mf = Arc::new(MeasurementFields::new());
                inner.fields.insert(to_string!(name), Arc::clone(&mf));
                mf
            }
        };

        mf
    }

    /// Removes a field set for a measurement.
    pub fn delete(&self, name: &str) {
        let mut inner = self.inner.write();
        let _ = inner.fields.remove(name);
    }

    /// Executes fn and removes a field set from a measurement under lock.
    pub fn delete_with_lock<F, E>(&self, name: &[u8], mut f: F) -> Result<(), E>
    where
        F: FnMut() -> Result<(), E>,
    {
        let mut inner = self.inner.write();

        f()?;

        let _ = inner
            .fields
            .remove(unsafe { std::str::from_utf8_unchecked(name) });

        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.inner.read().fields.is_empty()
    }

    pub fn save(&self) -> Result<()> {
        // current version
        let mut v = 0;
        // Is the MeasurementFieldSet empty?
        let mut is_empty = false;
        // marshaled MeasurementFieldSet
        let b = {
            let mut inner = self.inner.write();

            inner.memory_version += 1;
            v = inner.memory_version;
            // If no fields left, remove the fields index file
            if inner.fields.is_empty() {
                is_empty = true;
                if self.path.exists() {
                    fs::remove_file(&self.path)?;
                }
                inner.written_version = inner.memory_version;
                Ok(vec![])
            } else {
                self.marshal_measurement_field_set_no_lock(&inner.fields)
            }
        }?;

        if is_empty {
            return Ok(());
        }

        // Write the new index to a temp file and rename when it's sync'd
        // if it is still the most recent memoryVersion of the MeasurementFields
        let path = self.path.to_str().unwrap().to_string() + "." + &v.to_string() + ".tmp";

        let mut fd = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)?;
        let stat = fd.metadata()?;
        stat.permissions().set_mode(0o666);
        if let Err(e) = fd.write(&FIELDS_INDEX_MAGIC_NUMBER) {
            let _ = fs::remove_file(&path);
            return Err(e.into());
        }

        if let Err(e) = fd.write(&b) {
            let _ = fs::remove_file(&path);
            return Err(e.into());
        }

        if let Err(e) = fd.sync_all() {
            let _ = fs::remove_file(&path);
            return Err(e.into());
        }

        //close file handle before renaming to support Windows
        drop(fd);

        let mut inner = self.inner.write();
        // Check if a later modification and save of fields has superseded ours
        // If so, we are successfully done! We were beaten by a later call
        // to this function
        if inner.written_version > v {
            return Ok(());
        }

        if let Err(e) = fs::rename(&path, &self.path) {
            let _ = fs::remove_file(&path);
            return Err(e.into());
        }

        // TODO: SyncDir(self.path) ?

        // Update the written version to the current version
        inner.written_version = v;

        Ok(())
    }

    fn marshal_measurement_field_set_no_lock(
        &self,
        fields: &HashMap<String, Arc<MeasurementFields>>,
    ) -> Result<Vec<u8>> {
        let mut pb = meta::MeasurementFieldSet {
            measurements: Vec::with_capacity(fields.len()),
        };

        for (name, mf) in fields.iter() {
            let mut imf = meta::MeasurementFields {
                name: name.as_bytes().to_vec(),
                fields: Vec::with_capacity(mf.field_n() as usize),
            };

            mf.for_each_field(|field, typ| {
                imf.fields.push(meta::Field {
                    name: field.as_bytes().to_vec(),
                    typ: typ as i32,
                });
                true
            });

            pb.measurements.push(imf);
        }

        Ok(pb.encode_to_vec())
    }

    fn load(&self) -> Result<()> {
        let mut inner = self.inner.write();

        let mut fd = match std::fs::OpenOptions::new().read(true).open(&self.path) {
            Ok(fd) => fd,
            Err(e) => {
                if e.kind() == std::io::ErrorKind::NotFound {
                    return Ok(());
                } else {
                    return Err(e.into());
                }
            }
        };

        let mut magic = [0u8; 4];
        let _ = fd.read(&mut magic)?;

        ensure!(magic == FIELDS_INDEX_MAGIC_NUMBER, UnknownFieldsFormatSnafu);

        let mut b = Vec::new();
        let _ = fd.read_to_end(&mut b)?;

        let pb = meta::MeasurementFieldSet::decode(&mut std::io::Cursor::new(&mut b))
            .context(ProstDecodeSnafu)?;

        inner.fields = HashMap::new();
        for measurement in pb.measurements.iter() {
            let mut fields = Box::new(HashMap::new());
            for field in measurement.fields.iter() {
                unsafe {
                    let f = Field {
                        id: 0,
                        name: to_string!(field.name),
                        typ: field.typ as FieldType,
                    };
                    fields.insert(to_string!(field.name), f);
                }
            }
            let set = MeasurementFields::new();
            set.fields
                .store(Box::into_raw(fields), atomic::Ordering::SeqCst);
            inner
                .fields
                .insert(to_string!(measurement.name), Arc::new(set));
        }

        Ok(())
    }
}

/// Field represents a series field. All of the fields must be hashable.
#[derive(Clone)]
pub struct Field {
    pub id: u8,
    pub name: String,
    pub typ: FieldType,
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::models::{BOOL, FLOAT, INTEGER, STRING, UNSIGNED};
    use prost::Message;
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn field_type_conflict_semantics_are_unchanged() {
        let fields = MeasurementFields::new();
        fields.create_field_if_not_exists(b"value", FLOAT).unwrap();
        fields.create_field_if_not_exists(b"value", FLOAT).unwrap();
        fields
            .create_field_if_not_exists(b"count", INTEGER)
            .unwrap();

        assert!(matches!(
            fields.create_field_if_not_exists(b"value", INTEGER),
            Err(Error::FieldTypeConflict)
        ));
    }

    #[test]
    fn persisted_field_type_discriminants_round_trip_unchanged() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("fields.idx");
        let field_set = MeasurementFieldSet::new(&path).unwrap();
        let fields = field_set.create_fields_if_not_exists(b"cpu");
        let expected = [
            ("float", FLOAT),
            ("integer", INTEGER),
            ("unsigned", UNSIGNED),
            ("string", STRING),
            ("boolean", BOOL),
        ];

        for (name, field_type) in expected {
            fields
                .create_field_if_not_exists(name.as_bytes(), field_type)
                .unwrap();
        }
        field_set.save().unwrap();

        let bytes = fs::read(&path).unwrap();
        assert_eq!(
            &bytes[..FIELDS_INDEX_MAGIC_NUMBER.len()],
            &FIELDS_INDEX_MAGIC_NUMBER
        );
        let persisted = meta::MeasurementFieldSet::decode(&mut std::io::Cursor::new(
            &bytes[FIELDS_INDEX_MAGIC_NUMBER.len()..],
        ))
        .unwrap();
        let persisted_types = persisted.measurements[0]
            .fields
            .iter()
            .map(|field| (to_string!(field.name), field.typ))
            .collect::<HashMap<_, _>>();
        for (name, field_type) in expected {
            assert_eq!(persisted_types[name], i32::from(field_type));
        }

        let reopened = MeasurementFieldSet::new(&path).unwrap();
        let reopened_fields = reopened.fields(b"cpu").unwrap();
        for (name, field_type) in expected {
            assert_eq!(reopened_fields.field(name).unwrap().typ, field_type);
        }
    }
}
