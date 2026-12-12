// py_type_cache.hpp — One-time cache of Python type objects.
//
// Core types are initialized when the bindings load; optional value types register on import.
// Uses raw CPython API (not pybind11) because
// these cached PyObject* are compared via PyObject_IsInstance in the
// hot DetectParamTypes loop — wrapping them in py::object would add
// unnecessary ref-count traffic on every parameter.
//
// Cache entries own references; the optional entries can be replaced on module reload.

#pragma once
#include <Python.h>
#include <datetime.h>
#include <pybind11/pybind11.h>

#include "py_ref.hpp"  // steal / borrow

namespace py = pybind11;

namespace PyTypeCache {

// Owned references survive process shutdown without running Python destructors.
inline PyObject* datetime_class = nullptr;
inline PyObject* date_class = nullptr;
inline PyObject* time_class = nullptr;
inline PyObject* decimal_class = nullptr;
inline PyObject* uuid_class = nullptr;
inline PyObject* json_class = nullptr;
inline PyObject* vector_class = nullptr;
inline PyObject* vector_from_trusted = nullptr;
inline bool cache_initialized = false;

// Import a module and extract an attribute. Returns a new reference.
inline PyObject* import_attr(const char* module_name, const char* attr_name) {
    py::object mod = steal(PyImport_ImportModule(module_name));
    if (!mod) throw py::error_already_set();
    PyObject* attr = PyObject_GetAttrString(mod.ptr(), attr_name);
    if (!attr) throw py::error_already_set();
    return attr;
}

// One-time init. Uses local py::objects so exception cleanup is automatic;
// only .release() into globals after ALL acquisitions succeed.
inline void initialize() {
    if (cache_initialized) return;

    PyDateTime_IMPORT;
    if (PyDateTimeAPI == nullptr) throw py::error_already_set();

    py::object dt_mod = steal(PyImport_ImportModule("datetime"));
    if (!dt_mod) throw py::error_already_set();

    py::object dt_cls  = steal(PyObject_GetAttrString(dt_mod.ptr(), "datetime"));
    py::object date_cls = steal(PyObject_GetAttrString(dt_mod.ptr(), "date"));
    py::object time_cls = steal(PyObject_GetAttrString(dt_mod.ptr(), "time"));
    if (!dt_cls || !date_cls || !time_cls) throw py::error_already_set();

    py::object dec_cls  = steal(import_attr("decimal", "Decimal"));
    py::object uuid_cls = steal(import_attr("uuid", "UUID"));

    // Commit to globals — all acquisitions succeeded.
    datetime_class = dt_cls.release().ptr();
    date_class     = date_cls.release().ptr();
    time_class     = time_cls.release().ptr();
    decimal_class  = dec_cls.release().ptr();
    uuid_class     = uuid_cls.release().ptr();
    cache_initialized = true;
}

inline PyObject* get_datetime_class() { return datetime_class; }
inline PyObject* get_date_class()     { return date_class; }
inline PyObject* get_time_class()     { return time_class; }
inline PyObject* get_decimal_class()  { return decimal_class; }
inline PyObject* get_uuid_class()     { return uuid_class; }
// The defining modules register the real classes. Scalar binding never does
// an import or a sys.modules lookup to discover a type that cannot be present.
inline void register_json(const py::type& cls) {
    Py_XSETREF(json_class, Py_NewRef(cls.ptr()));
}

inline void register_vector(const py::type& cls) {
    py::object trusted = cls.attr("_from_trusted");
    if (!PyCallable_Check(trusted.ptr()))
        throw py::type_error("Vector._from_trusted must be callable");
    Py_XSETREF(vector_class, Py_NewRef(cls.ptr()));
    Py_XSETREF(vector_from_trusted, trusted.release().ptr());
}

inline py::object get_datetime_class_obj() { return borrow(datetime_class); }
inline py::object get_date_class_obj()     { return borrow(date_class); }
inline py::object get_time_class_obj()     { return borrow(time_class); }
inline py::object get_decimal_class_obj()  { return borrow(decimal_class); }
inline py::object get_uuid_class_obj()     { return borrow(uuid_class); }

}  // namespace PyTypeCache
