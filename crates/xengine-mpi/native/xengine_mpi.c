#include <hdf5.h>
#include <mpi.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static MPI_Comm control_comm = MPI_COMM_NULL;
static MPI_Comm coord_comm = MPI_COMM_NULL;
static MPI_Comm io_comm = MPI_COMM_NULL;

typedef struct {
    hid_t file, vis, count, flags, integration_id, sample0_start, sample0_end, present;
    unsigned long long ntime, nblocks, nchan, ncorr;
    int last_mode;
    unsigned int no_collective_cause;
} xmpi_writer;

#define CHECK_MPI(x) do { if ((x) != MPI_SUCCESS) return -1; } while (0)
#define CHECK_H5(x) do { if ((x) < 0) return -1; } while (0)

int xmpi_init(int *rank, int *size, int *provided) {
    int initialized = 0;
    MPI_Initialized(&initialized);
    if (!initialized) CHECK_MPI(MPI_Init_thread(NULL, NULL, MPI_THREAD_MULTIPLE, provided));
    else MPI_Query_thread(provided);
    CHECK_MPI(MPI_Comm_rank(MPI_COMM_WORLD, rank));
    CHECK_MPI(MPI_Comm_size(MPI_COMM_WORLD, size));
    CHECK_MPI(MPI_Comm_dup(MPI_COMM_WORLD, &control_comm));
    CHECK_MPI(MPI_Comm_dup(MPI_COMM_WORLD, &coord_comm));
    CHECK_MPI(MPI_Comm_dup(MPI_COMM_WORLD, &io_comm));
    MPI_Comm_set_errhandler(control_comm, MPI_ERRORS_RETURN);
    MPI_Comm_set_errhandler(coord_comm, MPI_ERRORS_RETURN);
    MPI_Comm_set_errhandler(io_comm, MPI_ERRORS_RETURN);
    return 0;
}

int xmpi_finalize(void) {
    if (control_comm != MPI_COMM_NULL) MPI_Comm_free(&control_comm);
    if (coord_comm != MPI_COMM_NULL) MPI_Comm_free(&coord_comm);
    if (io_comm != MPI_COMM_NULL) MPI_Comm_free(&io_comm);
    int finalized = 0; MPI_Finalized(&finalized);
    return finalized ? 0 : MPI_Finalize();
}
int xmpi_barrier_control(void) { return MPI_Barrier(control_comm) == MPI_SUCCESS ? 0 : -1; }
int xmpi_barrier_io(void) { return MPI_Barrier(io_comm) == MPI_SUCCESS ? 0 : -1; }
int xmpi_bcast(void *data, int length, int root) {
    return MPI_Bcast(data, length, MPI_BYTE, root, control_comm) == MPI_SUCCESS ? 0 : -1;
}
int xmpi_bcast_u64(uint64_t *value, int root) {
    return MPI_Bcast(value, 1, MPI_UINT64_T, root, control_comm) == MPI_SUCCESS ? 0 : -1;
}
int xmpi_all_true(int local, int *all) {
    return MPI_Allreduce(&local, all, 1, MPI_INT, MPI_LAND, coord_comm) == MPI_SUCCESS ? 0 : -1;
}
int xmpi_gather_hash(const unsigned char *local, unsigned char *all, int root) {
    return MPI_Gather(local, 32, MPI_BYTE, all, 32, MPI_BYTE, root, io_comm) == MPI_SUCCESS ? 0 : -1;
}
int xmpi_abort(int code) { return MPI_Abort(MPI_COMM_WORLD, code); }

static hid_t create_dataset(hid_t file, const char *name, hid_t type, int ndims,
                            const hsize_t *dims, const void *fill) {
    hid_t space = H5Screate_simple(ndims, dims, NULL);
    if (space < 0) return -1;
    hid_t dcpl = H5Pcreate(H5P_DATASET_CREATE);
    if (dcpl < 0) { H5Sclose(space); return -1; }
    hsize_t chunk[5] = {1, 1, 1, 1, 1};
    for (int i = 0; i < ndims; ++i) chunk[i] = dims[i];
    chunk[0] = 1;
    if (ndims >= 4) chunk[1] = 1;
    if (H5Pset_chunk(dcpl, ndims, chunk) < 0 ||
        H5Pset_alloc_time(dcpl, H5D_ALLOC_TIME_INCR) < 0 ||
        H5Pset_fill_time(dcpl, H5D_FILL_TIME_NEVER) < 0) {
        H5Pclose(dcpl); H5Sclose(space); return -1;
    }
    if (fill && H5Pset_fill_value(dcpl, type, fill) < 0) { H5Pclose(dcpl); H5Sclose(space); return -1; }
    hid_t ds = H5Dcreate2(file, name, type, space, H5P_DEFAULT, dcpl, H5P_DEFAULT);
    H5Pclose(dcpl); H5Sclose(space); return ds;
}

static int write_bytes_collective(hid_t file, const char *name, const unsigned char *data,
                                  unsigned long long length) {
    hsize_t dims[1] = { length ? length : 1 };
    hid_t ds = create_dataset(file, name, H5T_NATIVE_UCHAR, 1, dims, NULL);
    if (ds < 0) return -1;
    hid_t dxpl = H5Pcreate(H5P_DATASET_XFER); CHECK_H5(dxpl);
    CHECK_H5(H5Pset_dxpl_mpio(dxpl, H5FD_MPIO_COLLECTIVE));
    int rc = H5Dwrite(ds, H5T_NATIVE_UCHAR, H5S_ALL, H5S_ALL, dxpl, data);
    H5Pclose(dxpl); H5Dclose(ds); return rc < 0 ? -1 : 0;
}

void *xmpi_writer_open(const char *path, unsigned long long ntime,
                       unsigned long long nblocks, unsigned long long nchan,
                       unsigned long long ncorr, const unsigned short *baseline_pairs,
                       const unsigned char *metadata_json, unsigned long long metadata_len) {
    xmpi_writer *w = calloc(1, sizeof(*w)); if (!w) return NULL;
    w->file=w->vis=w->count=w->flags=w->integration_id=w->sample0_start=w->sample0_end=w->present=-1;
    w->ntime=ntime; w->nblocks=nblocks; w->nchan=nchan; w->ncorr=ncorr;
    hid_t fapl = H5Pcreate(H5P_FILE_ACCESS); if (fapl < 0) goto fail;
    if (H5Pset_fapl_mpio(fapl, io_comm, MPI_INFO_NULL) < 0) { H5Pclose(fapl); goto fail; }
    w->file = H5Fcreate(path, H5F_ACC_TRUNC, H5P_DEFAULT, fapl); H5Pclose(fapl);
    if (w->file < 0) goto fail;
    hid_t g1=H5Gcreate2(w->file,"/visibility",H5P_DEFAULT,H5P_DEFAULT,H5P_DEFAULT);
    hid_t g2=H5Gcreate2(w->file,"/quality",H5P_DEFAULT,H5P_DEFAULT,H5P_DEFAULT);
    hid_t g3=H5Gcreate2(w->file,"/time",H5P_DEFAULT,H5P_DEFAULT,H5P_DEFAULT);
    hid_t g4=H5Gcreate2(w->file,"/metadata",H5P_DEFAULT,H5P_DEFAULT,H5P_DEFAULT);
    if (g1<0||g2<0||g3<0||g4<0) goto fail;
    H5Gclose(g1);H5Gclose(g2);H5Gclose(g3);H5Gclose(g4);
    hsize_t d5[5]={ntime,nblocks,nchan,ncorr,2}, d4[4]={ntime,nblocks,nchan,ncorr}, d1[1]={ntime};
    double zero_d=0; uint64_t zero_u64=0; uint8_t one=1, zero_u8=0;
    w->vis=create_dataset(w->file,"/visibility/sum",H5T_NATIVE_DOUBLE,5,d5,&zero_d);
    w->count=create_dataset(w->file,"/quality/valid_count",H5T_NATIVE_UINT64,4,d4,&zero_u64);
    w->flags=create_dataset(w->file,"/quality/flags",H5T_NATIVE_UCHAR,4,d4,&one);
    w->integration_id=create_dataset(w->file,"/time/integration_id",H5T_NATIVE_UINT64,1,d1,&zero_u64);
    w->sample0_start=create_dataset(w->file,"/time/sample0_start",H5T_NATIVE_UINT64,1,d1,&zero_u64);
    w->sample0_end=create_dataset(w->file,"/time/sample0_end",H5T_NATIVE_UINT64,1,d1,&zero_u64);
    w->present=create_dataset(w->file,"/time/integration_present",H5T_NATIVE_UCHAR,1,d1,&zero_u8);
    if(w->vis<0||w->count<0||w->flags<0||w->integration_id<0||w->sample0_start<0||w->sample0_end<0||w->present<0) goto fail;
    hsize_t bp_dims[2]={ncorr,2};
    hid_t bp=create_dataset(w->file,"/metadata/baseline_pairs",H5T_NATIVE_USHORT,2,bp_dims,NULL);
    if(bp<0) goto fail;
    hid_t dx=H5Pcreate(H5P_DATASET_XFER); if(dx<0) goto fail;
    if(H5Pset_dxpl_mpio(dx,H5FD_MPIO_COLLECTIVE)<0 || H5Dwrite(bp,H5T_NATIVE_USHORT,H5S_ALL,H5S_ALL,dx,baseline_pairs)<0) {H5Pclose(dx);H5Dclose(bp);goto fail;}
    H5Pclose(dx);H5Dclose(bp);
    if(write_bytes_collective(w->file,"/metadata/json",metadata_json,metadata_len)<0) goto fail;
    return w;
fail:
    if(w) { if(w->file>=0) H5Fclose(w->file); free(w); } return NULL;
}

static int write_slab(xmpi_writer *w, hid_t ds, hid_t type, int ndims,
                      unsigned long long time_index, unsigned long long block_start,
                      unsigned long long block_count, const void *data) {
    hsize_t start5[5]={time_index,block_start,0,0,0};
    hsize_t count5[5]={1,block_count,w->nchan,w->ncorr,2};
    if(ndims==4) count5[4]=1;
    hid_t file_space=H5Dget_space(ds); if(file_space<0)return -1;
    if(H5Sselect_hyperslab(file_space,H5S_SELECT_SET,start5,NULL,count5,NULL)<0){H5Sclose(file_space);return -1;}
    hid_t mem_space=H5Screate_simple(ndims,count5,NULL); if(mem_space<0){H5Sclose(file_space);return -1;}
    hid_t dx=H5Pcreate(H5P_DATASET_XFER); if(dx<0){H5Sclose(mem_space);H5Sclose(file_space);return -1;}
    H5Pset_dxpl_mpio(dx,H5FD_MPIO_COLLECTIVE);
    int rc=H5Dwrite(ds,type,mem_space,file_space,dx,data);
    H5D_mpio_actual_io_mode_t mode; uint32_t local=0,global=0;
    if(H5Pget_mpio_actual_io_mode(dx,&mode)>=0) w->last_mode=(int)mode;
    if(H5Pget_mpio_no_collective_cause(dx,&local,&global)>=0) w->no_collective_cause=global;
    H5Pclose(dx);H5Sclose(mem_space);H5Sclose(file_space);return rc<0?-1:0;
}

static int write_time_value(hid_t ds, hid_t type, unsigned long long index, const void *value, int rank) {
    hid_t fs=H5Dget_space(ds); if(fs<0)return -1;
    hsize_t one[1]={1}, start[1]={index};
    hid_t ms;
    if(rank==0) { H5Sselect_hyperslab(fs,H5S_SELECT_SET,start,NULL,one,NULL); ms=H5Screate_simple(1,one,NULL); }
    else { H5Sselect_none(fs); ms=H5Screate(H5S_NULL); }
    hid_t dx=H5Pcreate(H5P_DATASET_XFER); H5Pset_dxpl_mpio(dx,H5FD_MPIO_COLLECTIVE);
    int rc=H5Dwrite(ds,type,ms,fs,dx,value);
    H5Pclose(dx);H5Sclose(ms);H5Sclose(fs);return rc<0?-1:0;
}

int xmpi_writer_write(void *handle, unsigned long long time_index,
                      unsigned long long block_start, unsigned long long block_count,
                      const double *vis, const uint64_t *count, const uint8_t *flags,
                      uint64_t integration_id, uint64_t sample_start, uint64_t sample_end) {
    xmpi_writer *w=handle; int rank=0; MPI_Comm_rank(io_comm,&rank); uint8_t present=1;
    if(time_index>=w->ntime || block_start+block_count>w->nblocks) return -1;
    if(write_slab(w,w->vis,H5T_NATIVE_DOUBLE,5,time_index,block_start,block_count,vis)<0)return -1;
    if(write_slab(w,w->count,H5T_NATIVE_UINT64,4,time_index,block_start,block_count,count)<0)return -1;
    if(write_slab(w,w->flags,H5T_NATIVE_UCHAR,4,time_index,block_start,block_count,flags)<0)return -1;
    if(write_time_value(w->integration_id,H5T_NATIVE_UINT64,time_index,&integration_id,rank)<0)return -1;
    if(write_time_value(w->sample0_start,H5T_NATIVE_UINT64,time_index,&sample_start,rank)<0)return -1;
    if(write_time_value(w->sample0_end,H5T_NATIVE_UINT64,time_index,&sample_end,rank)<0)return -1;
    return write_time_value(w->present,H5T_NATIVE_UCHAR,time_index,&present,rank);
}

int xmpi_writer_mode(void *handle, unsigned int *cause) { xmpi_writer*w=handle;*cause=w->no_collective_cause;return w->last_mode; }
int xmpi_writer_close(void *handle) {
    xmpi_writer*w=handle; if(!w)return -1; int rc=0;
    hid_t ids[]={w->present,w->sample0_end,w->sample0_start,w->integration_id,w->flags,w->count,w->vis};
    for(size_t i=0;i<sizeof(ids)/sizeof(ids[0]);i++) if(ids[i]>=0 && H5Dclose(ids[i])<0)rc=-1;
    if(H5Fflush(w->file,H5F_SCOPE_GLOBAL)<0)rc=-1;
    if(H5Fclose(w->file)<0) rc=-1;
    free(w);
    return rc;
}
