mod async_reader;
mod name_mapping;
mod statistics;

pub(crate) use name_mapping::map_statistics_by_name;
pub(crate) use statistics::read_file_statistics;
