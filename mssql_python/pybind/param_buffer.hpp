// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#pragma once

#include <algorithm>
#include <memory>
#include <string>
#include <utility>
#include <vector>

template <typename ParamType, typename... CtorArgs>
ParamType* AllocateParamBuffer(std::vector<std::shared_ptr<void>>& buffers, CtorArgs&&... args) {
    buffers.emplace_back(new ParamType(std::forward<CtorArgs>(args)...),
                         std::default_delete<ParamType>());
    return static_cast<ParamType*>(buffers.back().get());
}

// Previous storage is admitted only for an identical, native-only parameter
// signature, which also fixes the concrete types and order of these allocations.
struct ExecuteParamBuffers {
    std::vector<std::shared_ptr<void>>& current;
    const std::vector<std::shared_ptr<void>>* previous;

    void push_back(std::shared_ptr<void> buffer) { current.push_back(std::move(buffer)); }
};

template <typename T>
static bool UpdateParamBuffer(T& target, T&& value) {
    target = std::move(value);
    return true;
}

template <typename Char>
static bool UpdateParamBuffer(std::basic_string<Char>& target, std::basic_string<Char>&& value) {
    if (target.size() != value.size())
        return false;
    std::copy(value.begin(), value.end(), target.begin());
    return true;
}

template <typename ParamType, typename... CtorArgs>
ParamType* AllocateParamBuffer(ExecuteParamBuffers& buffers, CtorArgs&&... args) {
    const size_t index = buffers.current.size();
    if (buffers.previous && index < buffers.previous->size()) {
        ParamType value(std::forward<CtorArgs>(args)...);
        const auto& previous = (*buffers.previous)[index];
        auto* target = static_cast<ParamType*>(previous.get());
        if (UpdateParamBuffer(*target, std::move(value))) {
            buffers.current.push_back(previous);
            return target;
        }
        return AllocateParamBuffer<ParamType>(buffers.current, std::move(value));
    }
    return AllocateParamBuffer<ParamType>(buffers.current, std::forward<CtorArgs>(args)...);
}
